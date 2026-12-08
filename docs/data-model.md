# Modelo de datos

Hay tres almacenes con propósitos distintos y ninguno es redundante:

| Almacén | Rol | Consistencia | Quién escribe |
|---|---|---|---|
| DynamoDB | Fuente de verdad | Fuerte por ítem | API, gRPC, ingesta |
| Aurora MySQL | Read model para reporting | Eventual | API (proyección), job batch |
| Redis | Caché y contadores | Best-effort | API |

La regla que sostiene todo: **nada se lee de Aurora para tomar una decisión de
escritura.** Aurora puede ir un segundo por detrás; DynamoDB no.

---

## 1. DynamoDB: una sola tabla

```
Tabla: orderflow-orders
  PK  (HASH)   pk      string
  SK  (RANGE)  sk      string
  GSI gsi1:  gsi1pk (HASH), gsi1sk (RANGE)

  Billing: PAY_PER_REQUEST
  PITR:    35 días
  SSE:     KMS, clave dedicada
```

> La tabla se aprovisiona fuera de este repositorio (no hay Terraform aquí).
> Estos valores son la configuración esperada en AWS, no un artefacto incluido.

Una tabla sostiene dos tipos de ítem. El prefijo de la partition key los separa:

```mermaid
flowchart TB
    subgraph T["orderflow-orders"]
        direction TB
        O1["pk: ORDER#uuid<br/>sk: META<br/>gsi1pk: CUSTOMER#id<br/>gsi1sk: updated_at ISO"]
        I1["pk: INGEST#s3key#etag<br/>sk: MARKER<br/>ttl: +90d"]
    end

    subgraph "Acceso 1: por id"
        Q1["GetItem(pk=ORDER#id, sk=META)"]
    end

    subgraph "Acceso 2: timeline del cliente"
        Q2["Query(gsi1pk=CUSTOMER#id,<br/>ScanIndexForward=false)"]
    end

    subgraph "Acceso 3: idempotencia"
        Q3["GetItem(pk=INGEST#key#etag,<br/>ConsistentRead=true)"]
    end

    O1 --> Q1
    O1 --> Q2
    I1 --> Q3
```

### Ítem de pedido

| Atributo | Tipo | Notas |
|---|---|---|
| `pk` | S | `ORDER#<uuid4>` |
| `sk` | S | siempre `META` |
| `order_id` | S | desnormalizado: el GSI no proyecta la pk |
| `customer_id` | S | |
| `status` | S | `draft` \| `placed` \| `reserved` \| `shipped` \| `cancelled` |
| `currency` | S | `USD` \| `EUR` \| `COP` |
| `total_amount` | S | **string**, no número — ver §4 |
| `lines` | L | lista de mapas `{sku, quantity, unit_price, currency}` |
| `version` | N | contador de transiciones, base del locking optimista |
| `created_at` | S | ISO-8601 con offset |
| `updated_at` | S | ISO-8601 con offset |
| `gsi1pk` | S | `CUSTOMER#<customer_id>` |
| `gsi1sk` | S | copia de `updated_at` |
| `source` | S | sólo en ítems ingeridos: `s3://bucket/key` |

Los atributos `gsi1pk`/`gsi1sk` los añade el repositorio al guardar, no
`ToRecord`: así el agregado no conoce el índice y la serialización de caché sigue
siendo la misma que la del ítem lógico.

**Por qué `total_amount` es string.** DynamoDB acepta `Number` de hasta 38
dígitos, pero el SDK de Go lo entrega como `types.AttributeValue` y obliga a
negociar precisión. Guardar el total ya formateado por `Money` elimina la clase
entera de bugs de redondeo en el borde y mantiene una sola representación entre
API, gRPC y almacén. El coste es que no se puede sumar en DynamoDB — y no hace
falta: para eso está Aurora.

**Por qué `gsi1sk` duplica `updated_at`.** El GSI no puede ordenar por un
atributo que no sea su sort key. Duplicar el timestamp permite "últimos pedidos
del cliente" con un `Query` descendente en vez de traer todo y ordenar en
memoria.

### Ítem marcador de ingesta

```
pk: INGEST#<s3-key>#<etag>
sk: MARKER
written:      <n>
rejected:     <n>
completed_at: <ISO-8601>
ttl:          <epoch + 90 días>
```

Existe porque S3 entrega eventos **at least once**. Sin el marcador, una
redelivery duplicaría pedidos. La lectura usa `ConsistentRead=true` a propósito:
un `get_item` eventual después de un `put_item` reciente puede devolver vacío y
abrir la puerta justo a la duplicación que se quiere evitar.

El `ttl` no es cosmético: 90 días es más que la retención de S3 en la práctica, y
sin él la tabla acumularía un ítem por objeto ingerido para siempre.

---

## 2. Aurora MySQL: el read model

Una proyección, no una copia. Sólo contiene las columnas que las consultas de
reporting necesitan, y el job batch la puede reconstruir desde DynamoDB.

```mermaid
erDiagram
    orders {
        char36 order_id PK
        varchar64 customer_id
        varchar16 status
        char3 currency
        decimal18_2 total_amount
        text lines_json
        int version
        datetime6 created_at
        datetime6 updated_at
    }

    order_daily_stats {
        date stat_day PK
        char3 currency PK
        int orders_count
        decimal18_2 revenue
    }

    order_daily_status {
        date stat_day PK
        varchar16 status PK
        int orders
    }

    order_daily_skus {
        date stat_day PK
        varchar64 sku PK
        int units
    }
```

### Índices y para qué sirve cada uno

```mermaid
flowchart LR
    subgraph "orders"
        IDX1["PK (order_id)<br/>GetItem"]
        IDX2["ix_orders_customer_status<br/>(customer_id, status)"]
        IDX3["ix_orders_status_created<br/>(status, created_at)"]
    end

    IDX1 --> U1["GET /v1/orders/id"]
    IDX2 --> U2["GET /v1/orders?customer_id=…"]
    IDX3 --> U3["count_by_status(since_days)"]
```

`ix_orders_status_created` responde a `CountByStatus` sin tocar la tabla
(`SELECT status, COUNT(*) WHERE created_at >= :cutoff GROUP BY status`). Es el
único sitio donde una consulta de reporting se hace contra `orders` directamente;
el resto lee las tablas agregadas.

### Las tablas agregadas no son redundancia

`order_daily_status` y `order_daily_skus` podrían derivarse de `orders` con un
`GROUP BY`. No se hace porque:

1. `orders` crece sin límite; un `COUNT(*) GROUP BY status` del mes pasado cuesta
   cada vez más por un número que ya no cambia.
2. El dashboard consulta cada 30 s; recalcular ese `GROUP BY` 2 880 veces al día
   es trabajo desperdiciado para un dato que el batch ya calculó una vez.
3. Separarlas permite ordenar por unidades en la tabla de SKUs, que es
   exactamente el orden que pide el "top N".

### El dialéctico del upsert

El mismo código corre contra MySQL (producción) y SQLite (tests), y las dos
gramáticas son distintas:

```sql
-- MySQL
INSERT ... ON DUPLICATE KEY UPDATE
    orders_count = orders_count + VALUES(orders_count)

-- SQLite
INSERT ... ON CONFLICT (stat_day, currency) DO UPDATE SET
    orders_count = orders_count + excluded.orders_count
```

El dialecto se elige al construir la proyección (`DialectMySQL` o
`DialectSQLite`) y cada sentencia se arma en su propio método:
`upsertOrderStatement`, `dailyStatsStatement`, `statusCountStatement` y
`skuStatement`. Cualquier otro dialecto devuelve `dependency_unavailable` en vez
de fallar en silencio. Es lo que permite que los tests de `internal/storage`
ejecuten SQL real en ambos caminos.

---

## 3. Redis: claves y TTLs

```
order:v1:<order_id>        string (JSON de ToRecord())   TTL 60 s
rl:<client_key>            hash {tokens, ts}             TTL ~burst/rate + 1 s
```

- `order:v1:` lleva versión en la clave: si cambia la forma del JSON, se sube a
  `v2` y no hay que invalidar nada; las claves viejas expiran solas.
- `rl:` no es un contador: es el estado del token bucket (`tokens` restantes y
  timestamp de la última recarga). La recarga es perezosa, así que el TTL sólo
  necesita cubrir el tiempo que tarda el bucket en llenarse.
- `client_key` es `tok:<sha256-prefix>` si hay `Authorization`, o `ip:<host>` si
  no. Usar el token evita que todos los clientes detrás de un NAT compartan
  bucket.

---

## 4. Dinero: decimal de extremo a extremo

```mermaid
flowchart LR
    J["JSON<br/>&quot;19.99&quot;"] --> S["Schema<br/>string"]
    S --> M["ParseMoney()<br/>decimal + quantize"]
    M --> C["cálculo<br/>Mul, Add"]
    C --> R["StringFixed()<br/>&quot;45.48&quot;"]
    R --> D["DynamoDB<br/>string"]
    R --> G["gRPC<br/>string"]
    R --> A["Aurora<br/>DECIMAL(18,2)"]

    F["float 19.99"] -.->|"rechazado 422"| X["✗"]
```

Invariantes que impone `Money`:

- El constructor exige `decimal.Decimal`; el borde HTTP rechaza `float` antes de
  llegar aquí.
- La cantidad se cuantiza al exponente de la moneda en construcción (`0.01` para
  USD/EUR, `1` para COP) con `RoundBank` (`shopspring/decimal`), que es
  *half-to-even* y por tanto no acumula sesgo.
- Sumar o restar monedas distintas devuelve `validation_error` — no hay conversión
  implícita.
- La multiplicación sólo acepta enteros (cantidades), nunca factores decimales.
- No se puede construir un `Money` negativo.

Hay un test explícito de que `unit_price: 19.99` (float en JSON) devuelve 422 en
vez de aceptarse silenciosamente.

---

## 5. Ciclo de vida del dato

```mermaid
flowchart TD
    A["POST /v1/orders"] --> B["DynamoDB PUT<br/>status=draft"]
    B --> C["proyección Aurora<br/>upsert orders"]
    C --> D["POST /place"]
    D --> E["DynamoDB UpdateItem condicional"]
    E --> F["proyección Aurora"]
    F --> G["evento OrderPlaced"]

    H["S3 raw/*.jsonl"] --> I["ingesta"]
    I --> J["DynamoDB PUT<br/>status=placed"]
    J --> K["marcador INGEST#..."]

    L["EventBridge 06:00"] --> M["batch aggregate"]
    M --> N["Scan DynamoDB por día"]
    N --> O["S3 aggregates/days/*/summary.json"]
    M --> P["upsert order_daily_*"]

    Q["job de reconciliación"] --> R["diff DynamoDB vs Aurora"]
    R -->|"faltantes"| C
```

Los pedidos ingeridos nacen en `placed`: el sistema upstream ya los aceptó, así
que no hay fase `draft` que replicar. Esta es la razón por la que la ingesta no
pasa por `OrderService` — escribiría `draft` y tendría que transicionar después
para nada.

**Reconciliación.** La proyección a Aurora puede fallar sin romper la escritura
(ver [architecture.md §6](./architecture.md#6-flujo-de-escritura-y-consistencia)).
`ReconcileProjection` reproyecta los ids que se le pasan (no hace diff) y
devuelve `(sincronizados, fallidos)` para que el operador vea el resultado en vez
de un booleano.
