# Pipelines de datos

Dos procesos escriben sin pasar por HTTP: la ingesta disparada por S3 (evento) y
el job batch (programado). Comparten dominio y validación, no comparten
transporte.

```mermaid
flowchart LR
    subgraph "Camino de escritura"
        S3[("S3 raw/")]
        L["ingest handler<br/>S3 ObjectCreated"]
        D1[("DynamoDB")]
        DLQ[("S3 rejects/")]
    end
    subgraph "Camino de agregación"
        EB["EventBridge 06:00 UTC"]
        B["orderflow aggregate"]
        D2[("DynamoDB")]
        A[("Aurora")]
        AG[("S3 aggregates/")]
    end

    S3 -->|"ObjectCreated"| L
    L -->|"BatchWriteItem"| D1
    L -->|"líneas inválidas"| DLQ
    EB --> B
    B -->|"Scan acotado al día"| D2
    B -->|"upsert"| A
    B -->|"summary.json"| AG
```

---

## 1. Ingesta por S3

### Disparador y formato

Un `PUT` en `raw/*.jsonl` emite `s3:ObjectCreated:*`. El archivo es NDJSON: un
objeto JSON por línea, sin array contenedor y sin coma entre registros. Es
deliberado — un `.json` con un array obliga a cargar el archivo entero para
parsearlo, y el caso de uso son ficheros de cientos de MB.

```jsonl
{"order_id":"550e8400-e29b-41d4-a716-446655440000","customer_id":"cust-1","currency":"USD","lines":[{"sku":"SKU-1","quantity":2,"unit_price":"19.99"}]}
{"order_id":"6ba7b810-9dad-11d1-80b4-00c04fd430c8","customer_id":"cust-2","lines":[{"sku":"SKU-9","quantity":1,"unit_price":"5.00"}]}
```

El handler también se puede ejecutar desde el CLI contra AWS (o endpoints
locales), sin Lambda:

```sh
orderflow ingest --event event.json     # o - para stdin
```

### Flujo completo

El evento se decodifica en `ingest.Event` (sólo `bucket`, `key` y `eTag` de cada
record); `Targets()` unescapea la key y valida que no falte ni bucket ni objeto.

```mermaid
sequenceDiagram
    autonumber
    participant S3 as S3
    participant L as Handler
    participant R as IterRecords
    participant V as ParseOrder
    participant D as DynamoDB
    participant R2 as S3 rejects/

    S3->>L: evento con bucket + key + eTag
    L->>L: ParseEvent + Targets() (puede haber varios objetos)
    loop por cada objeto
        L->>D: GetItem(INGEST#key#etag, ConsistentRead)
        alt marcador existe
            D-->>L: encontrado
            L->>L: skip (redelivery)
        else primera vez
            D-->>L: vacío
            L->>S3: head_object(key)
            S3-->>L: size
            L->>S3: get_object(key) → stream
            L->>R: IterRecords(stream)
            loop por línea
                R->>V: ParseOrder(record)
                alt válido
                    V-->>R: RawOrder
                    R->>R: acumular en lote de 25
                    R->>D: BatchPut (25 ítems)
                else inválido
                    V-->>R: error
                    R->>R: ParseReport.Rejected++
                end
            end
            L->>R2: rejects (sólo las líneas malas)
            L->>D: PutItem marcador + ttl 90d
            L-->>S3: return {parsed, rejected}
        end
    end
```

El chequeo del marcador ocurre **antes** del `HeadObject`: una redelivery se
resuelve con una sola lectura consistente, sin descargar metadatos ni objeto.

### Tres decisiones que definen el pipeline

**1. Streaming, no carga completa.** `IterRecords` recibe un `io.Reader` y
produce línea a línea con un `bufio.Reader` cuyo buffer está acotado por
`MaxRecordBytes`. En ningún punto hay un `ReadAll` del objeto: meter un fichero de
300 MB en memoria dentro de una Lambda de 256 MB es un OOM garantizado.

**2. Una línea mala no tumba el fichero.** `ParseOrder` devuelve error por
registro y el reader lo cuenta en `ParseReport`; las líneas que ni siquiera son
JSON también se rechazan con su motivo. Al final los rechazos van a S3 como
`{line, order_id, reason}`. Rechazar 3 de 100 000 registros y fallar el lote
entero sería la peor respuesta posible: se pierden 99 997 buenos y el cliente
reintenta desde cero.

**3. Idempotencia por `etag`.** S3 puede entregar el mismo evento dos veces (o la
Lambda puede reintentar tras un timeout). El `eTag` llega entre comillas y
`trimETag` las quita antes de formar la clave, así que `"abc"` y `abc` producen el
mismo marcador. El marcador `INGEST#<key>#<etag>` con
`ConsistentRead=true` hace que la segunda ejecución sea un no-op. El `ttl` de 90
días evita que los marcadores crezcan sin fin.

### Rechazos

Las líneas inválidas se escriben en:

```
rejects/YYYY/MM/DD/<nombre>.rejects.json
```

Para líneas inválidas, el payload es una lista de `{order_id, line, reason}`, con
`line` sólo en los rechazos que ocurren antes de parsear el registro (JSON
inválido, línea demasiado grande) y `order_id` sólo cuando el objeto sí se pudo
leer. El
payload retenido se corta en 1 000 entradas, pero `rejected` en el marcador
`INGEST#…` cuenta **todas** las líneas rechazadas: un payload truncado no debe
hacer que los contadores mientan. Si el handler no tiene un `DLQBucket`
configurado, se usa el mismo bucket de origen. Un objeto que excede el tamaño
máximo deja un rechazo de texto y se omite.

### Límites duros

| Constante | Valor | Razón |
|---|---|---|
| `MaxRecordBytes` | 64 KiB | Un pedido real pesa < 40 KB; más es basura o ataque |
| `MaxRecords` | 1 000 000 | Corta el bucle infinito por un stream corrupto |
| `MaxObjectBytes` | 512 MiB | Evita descargar un objeto absurdo en una Lambda |
| `BatchSize` | 25 | Máximo de `BatchWriteItem` |
| `maxRejectsKept` | 1 000 | Acota el payload del DLQ; `rejected` sigue contando todo |

El handler devuelve un `Result` con el total procesado y un `ObjectResult` por
objeto: `{key, parsed, written, rejected}` más las marcas `skipped` (marcador ya
existía) y `too_large` (objeto por encima de `MaxObjectBytes`). Los motivos
concretos de cada rechazo no viajan en la respuesta: van al objeto de rechazos.

### Modo "handler sin AWS"

`Handler` recibe las interfaces `storage.DynamoTable`, `S3Reader` y `S3Writer`.
En tests se pasan fakes en memoria; en producción, el cliente AWS. Eso permite
cubrir el handler completo sin credenciales ni red.
---

## 2. Agregación diaria (batch)

### Forma del job

```
scan (paginado) → agregado por día → summary.json a S3
→ upsert de las filas de Aurora
```

El job es **re-ejecutable para un día concreto**:

```sh
orderflow aggregate --day 2026-12-07
```

Sin `--day`, procesa ayer (UTC). No borra antes de escribir, porque los upserts
son incrementales — lo que obliga a que el cálculo sea idempotente por día, y lo
es: el agregado de un día depende sólo de los pedidos de ese día.

### Por qué no un GSI

El acceso es "todos los pedidos creados el día D". No existe índice por día y no
se añade uno: un GSI más encarece **cada escritura** de la API para servir a un
job que corre una vez al día. El `Scan` con `FilterExpression` sobre `created_at`
(Between de dos ISO-strings) es más barato en total, porque las escrituras son
muchas más que las agregaciones.

El filtro se hace en el servidor, no en Go, así que no se transfiere lo que no
sirve. Lo que sí se transfiere es lo leído antes de filtrar — DynamoDB cobra por
ítem examinado — y de ahí la restricción a un día: acota los ítems examinados a
los de esa ventana.

```mermaid
flowchart TD
    A["Run(day)"] --> B["ScanCreatedBetween(day 00:00, day 23:59)"]
    B --> C{"LastEvaluatedKey?"}
    C -->|sí| B
    C -->|no| D["orders del día"]
    D --> E["map: agrupar por currency"]
    D --> F["map: contar por status"]
    D --> G["map: contar unidades por SKU"]
    E --> H["DayAggregate"]
    F --> H
    G --> H
    H --> I["stats.AddRevenue(day, currency, n, revenue)"]
    H --> J["stats.RecordStatusCounts(day, {status: n})"]
    H --> K["stats.RecordSKUSales(day, {sku: units})"]
    H --> L["S3 aggregates/days/2026-12-07/summary.json"]
    H --> M["stats.Flush()"]
```

### Qué produce

```
aggregates/days/2026-12-07/summary.json
{
  "day": "2026-12-07",
  "orders": 1420,
  "revenue": {"USD": "48210.55", "EUR": "9014.10"},
  "status_counts": {"placed": 900, "shipped": 500, "cancelled": 20},
  "top_skus": [["SKU-1", 812], ["SKU-2", 401]]
}
```

Y las filas correspondientes en `order_daily_stats`, `order_daily_status` y
`order_daily_skus`.

### Cuidado con el upsert aditivo

`orders_count = orders_count + VALUES(orders_count)` significa que re-ejecutar
el batch para un día ya procesado **suma de nuevo**. El job está diseñado para
correr una vez por día. Si hace falta recalcular, hay que borrar primero las
filas de ese día. Es una limitación conocida: una versión futura debería hacer
`REPLACE` por día o registrar un `batch_run` con el día ya aplicado.

---

## 3. Reconciliación

```mermaid
flowchart LR
    A["ReconcileProjection(ids)"] --> B["por cada id:<br/>DynamoDB Get"]
    B -->|existe| C["UpsertProjection(order)"]
    B -->|no existe| D["failed++"]
    C --> E["synced++"]
    E --> F["(synced, failed)"]
    D --> F
```

Reproyecta los ids que se le pasan; es seguro re-ejecutarlo. No hace un diff
contra Aurora: el operador decide qué ids reparar (por ejemplo, los de un rango
de fechas). Devuelve la tupla `(sincronizados, fallidos)` en vez de lanzar: un
fallo parcial no debe abortar el resto.

---

## 4. Límites operativos del pipeline

Todos los objetos que escribe el servicio lo hacen con `SSE-S3`
(`ServerSideEncryption: AES256`), tanto los rechazos como el `summary.json` del
batch. El bucket de entrada es responsabilidad del aprovisionamiento.

| Recurso | Límite | Qué pasa al alcanzarlo |
|---|---|---|
| Registros por fichero | 1 000 000 | Se corta y se reporta `record limit exceeded` |
| Bytes por registro | 64 KiB | Se rechaza esa línea |
| Bytes por objeto | 512 MiB | Se omite el objeto y se deja un rechazo |
| Escrituras por lote | 25 | Se envía y se abre lote nuevo |
| Timeout de Lambda (config) | 300 s | El evento se reintenta; el marcador aún no existe → reprocesa |
| Retención de marcadores | 90 días | Después, un evento viejo podría reprocesar (asumido) |
| Días por ejecución batch | 1 | El job procesa un día; el operador elige cuál |
