# Arquitectura

`orderflow` es una plataforma de ingesta y procesamiento de pedidos. Una misma
capa de servicio alimenta dos front doors — REST para clientes síncronos, gRPC
para tráfico interno — y tres procesos de escritura: la API, un handler de
ingesta disparado por S3 y un job batch de agregación.

Este documento describe **cómo está construido** y por qué. El detalle de cada
almacén está en [data-model.md](./data-model.md), los contratos en
[api.md](./api.md) y los pipelines en [pipelines.md](./pipelines.md).

---

## 1. Vista de contenedores

El sistema son cuatro unidades ejecutables (un solo binario con subcomandos) más
tres almacenes gestionados.

```mermaid
flowchart TB
    subgraph Clientes
        WEB["Web / App<br/>cliente final"]
        SVC["Servicios internos<br/>fulfilment, reporting"]
        UP["Sistema upstream<br/>ERP / OMS"]
    end

    subgraph Borde
        R53["Route 53"]
        ALB["Application Load Balancer<br/>TLS, WAF, ACM"]
    end

    subgraph "Plano de aplicación (ECS Fargate)"
        API["orderflow api<br/>REST :8080"]
        GRPC["orderflow grpc<br/>gRPC :50051"]
        BATCH["orderflow aggregate<br/>job diario"]
    end

    subgraph "Plano de datos"
        DDB[("DynamoDB<br/>orderflow-orders<br/>write of record")]
        AUR[("Aurora MySQL<br/>read model")]
        PROXY["RDS Proxy<br/>connection pooling"]
        REDIS[("ElastiCache Redis<br/>cache L2 + rate limit")]
        S3[("S3<br/>raw + aggregates + rejects")]
    end

    subgraph "Plano asíncrono"
        LAMBDA["ingest handler<br/>S3 ObjectCreated"]
        EB["EventBridge<br/>regla diaria"]
    end

    WEB --> R53 --> ALB --> API
    SVC -->|gRPC| GRPC
    UP -->|"PUT raw/*.jsonl"| S3

    API --> DDB
    API --> REDIS
    API --> PROXY --> AUR
    GRPC --> DDB
    GRPC --> AUR

    S3 -->|"s3:ObjectCreated"| LAMBDA
    LAMBDA --> DDB
    LAMBDA -->|"rechazos"| S3

    EB -->|"06:00 UTC"| BATCH
    BATCH --> DDB
    BATCH --> AUR
    BATCH --> S3
```

**Lectura clave:** DynamoDB es la única fuente de verdad para escrituras. Aurora
es una proyección derivada y Redis nunca lo es. Si Redis cae, el sistema degrada;
si Aurora cae, las lecturas de reporting fallan pero las escrituras no.

---

## 2. Capas y fronteras (arquitectura hexagonal)

La regla es unidireccional: `domain` no importa nada de infraestructura, y
`service` sólo conoce *puertos* declarados en `domain`, no adaptadores.

```mermaid
flowchart LR
    subgraph "Adaptadores de entrada"
        R1["internal/api<br/>REST"]
        G1["internal/grpcapi<br/>servicer"]
        L1["internal/ingest<br/>handler S3"]
        B1["internal/batch<br/>aggregate"]
    end

    subgraph "Aplicación"
        S1["internal/service<br/>OrderService"]
        S2["internal/security<br/>JWT + RBAC"]
    end

    subgraph "Dominio (puro)"
        D1["internal/domain/order.go<br/>Order, OrderLine"]
        D2["internal/domain/money.go<br/>Money"]
        D3["internal/domain/enums.go<br/>Transitions"]
        D4["internal/domain/ports.go<br/>interfaces"]
        D5["internal/domain/errors.go"]
    end

    subgraph "Adaptadores de salida"
        A1["internal/storage/dynamo.go"]
        A2["internal/storage/mysql.go"]
        A3["internal/storage/rediscache.go"]
        A4["internal/storage/memory.go"]
    end

    R1 --> S1
    G1 --> S1
    L1 --> D1
    B1 --> D1
    S1 --> D1 & D2 & D3 & D5
    S1 -.->|"depende de<br/>interfaces"| D4
    D4 -.->|"implementan"| A1 & A2 & A3 & A4
```

Consecuencias prácticas:

| Regla | Dónde se aplica | Qué evita |
|---|---|---|
| `domain` sin imports de AWS, SQL ni gRPC | `internal/domain` | Que las reglas de negocio dependan del proveedor cloud |
| Transiciones sólo en `Order.TransitionTo` | `internal/domain/order.go` | Que REST y gRPC validen distinto |
| Adaptadores detrás de interfaces | `internal/domain/ports.go` | Acoplar el servicio a DynamoDB |
| Dinero sólo como `decimal.Decimal` | `internal/domain/money.go` | Errores de coma flotante en totales |

---

## 3. Ciclo de vida de una petición REST

El orden de middlewares está fijado en `internal/api/server.go` (`Handler()`) y es
significativo: el rate limit corre **antes** del routing para que el tráfico no
autenticado no llegue a los handlers, y la autenticación vive en cada handler
para que el permiso requerido sea visible junto a la ruta. CORS sólo se monta
fuera de producción y únicamente responde al origen `http://localhost:3000`.

```mermaid
sequenceDiagram
    autonumber
    participant C as Cliente
    participant A as ALB
    participant M1 as RequestContext
    participant M2 as SecurityHeaders
    participant M3 as RateLimit
    participant H as Handler
    participant S as OrderService
    participant DD as DynamoDB
    participant R as Redis

    C->>A: POST /v1/orders
    A->>M1: forward + x-request-id
    M1->>M1: request_id = header o UUID
    M1->>M2: start timer
    M2->>M3: (headers al final)
    M3->>R: allow(client_key) vía Lua
    alt límite excedido
        M3-->>C: 429 {code, retry_after_ms}
    end
    M3->>H: verificar JWT
    alt token inválido
        H-->>C: 401 unauthenticated
    end
    alt sin permiso
        H-->>C: 403 permission_denied
    end
    H->>S: Create(CreateOrderCommand)
    S->>S: Order.AddLine() valida SKU, cantidad, moneda
    S->>DD: PutItem(ConditionExpression=attribute_not_exists(pk))
    DD-->>S: OK
    S->>R: invalidar caché (aún no existe)
    S-->>H: Order
    H-->>C: 201 + Location + x-request-id + Server-Timing
```

### Orden de middlewares

```mermaid
flowchart LR
    REQ["Request"] --> RC["RequestContext<br/>id, timing, log"]
    RC --> SH["SecurityHeaders<br/>CSP, XFO, nosniff"]
    SH --> RL["RateLimit<br/>token bucket"]
    RL --> RT["Router"]
    RT --> AUTH["Auth por handler<br/>JWT + permiso"]
    AUTH --> HND["Handler"]
    HND --> RESP["Response<br/>+ Server-Timing"]
```

### Envelope de error

Todas las salidas de error comparten forma, sin importar la capa que las origine:

```json
{
  "code": "conflict",
  "message": "illegal status transition",
  "details": {"current": "draft", "target": "shipped"},
  "request_id": "9f2c1a7b8e4d4c1e9a3f5b6c7d8e9f01"
}
```

`code` es un identificador estable; los adaptadores mapean error → HTTP y error →
gRPC status usando el tipo de error (`domain.AsDomainError`), nunca comparando
mensajes.

| Error de dominio | `code` | HTTP | gRPC |
|---|---|---|---|
| `NewValidationError` | `validation_error` | 422 | `INVALID_ARGUMENT` |
| `NewNotFound` | `not_found` | 404 | `NOT_FOUND` |
| `NewConflict` | `conflict` | 409 | `ABORTED` |
| `NewAuthError` | `unauthenticated` | 401 | `UNAUTHENTICATED` |
| `NewPermissionDenied` | `permission_denied` | 403 | `PERMISSION_DENIED` |
| `NewRateLimited` | `rate_limited` | 429 | `RESOURCE_EXHAUSTED` |
| `NewDependencyError` | `dependency_unavailable` | 503 | `UNAVAILABLE` |

---

## 4. Procesos y modos de ejecución

Un solo binario, cuatro roles (más `version`). El mismo grafo de objetos se
construye en `internal/container` y se elige por entorno.

```mermaid
flowchart LR
    BIN["orderflow"] --> CMD1["api"]
    BIN --> CMD2["grpc"]
    BIN --> CMD3["aggregate"]
    BIN --> CMD4["ingest"]

    CMD1 --> C1["HTTP server<br/>+ graceful shutdown"]
    CMD2 --> C2["gRPC server<br/>+ interceptors"]
    CMD3 --> C3["scan del día<br/>+ summary"]
    CMD4 --> C4["S3 event JSON<br/>o archivo local"]
```

`ORDERFLOW_ENV=local|test` usa adaptadores en memoria; cualquier otro entorno usa
DynamoDB, Aurora y Redis. Ver [operations.md](./operations.md).

---

## 5. Máquina de estados del pedido

Cinco estados, seis transiciones legales. Todo lo demás se rechaza con
`NewConflict` (409 / `ABORTED`), incluyendo el estado actual en `details` para
que el cliente pueda corregir sin adivinar.

```mermaid
stateDiagram-v2
    [*] --> draft: Create

    draft --> placed: Place
    draft --> cancelled: Cancel con razón

    placed --> reserved: reserva interna
    placed --> cancelled: Cancel con razón

    reserved --> shipped: Ship con carrier y tracking
    reserved --> cancelled: Cancel con razón

    shipped --> [*]
    cancelled --> [*]

    note right of draft
        Sólo en draft se pueden
        añadir líneas. AddLine()
        lanza un conflicto fuera.
    end note

    note right of shipped
        Estado terminal:
        Transitions[shipped] = ∅
    end note
```

Reglas que viven en el dominio y no en los adaptadores:

- `Place()` sobre un pedido sin líneas → `NewConflict("cannot place an empty order")`.
- `AddLine()` fuera de `draft` → `NewConflict`.
- Máximo 200 líneas por pedido y cantidad entre 1 y 10 000 por línea.
- `Total()` se **calcula**, nunca se almacena como estado mutable autoritativo: se
  deriva de `Lines` y se persiste sólo como lectura desnormalizada.

`reserved` no tiene endpoint público: lo alcanza el servicio de fulfilment. La
API expone `place`, `cancel` y `ship`; `ship` desde `draft` devuelve 409.

---

## 6. Flujo de escritura y consistencia

La frontera transaccional es **un agregado por llamada**. El orden importa:

```mermaid
flowchart TD
    A["OrderService.transition()"] --> B["repo.Get(id)"]
    B --> C["order.TransitionTo(target)<br/>valida Transitions"]
    C --> D{"¿repo implementa<br/>StatusUpdater?"}
    D -->|DynamoDB| E["UpdateItem condicional<br/>ConditionExpression: #s = :old"]
    D -->|memoria| F["Save(expected_version)"]
    E --> G{"ConditionalCheckFailedException?"}
    G -->|sí| H["conflict 409"]
    G -->|no| I["invalidar caché L1 + Redis"]
    F --> I
    I --> J["proyectar a Aurora<br/>upsert"]
    J --> K["publicar evento"]
    K --> L["return order"]
```

**Por qué este orden:** la escritura en DynamoDB va primero. Si la proyección a
Aurora falla, el dato autoritativo ya está a salvo y se puede reparar después con
`ReconcileProjection`. Si DynamoDB falla, no queda nada a medias. Lo único que no
es transaccional es el evento: se publica después del commit y puede perderse si
el proceso muere entre D y K — decisión consciente, se prefiere un pedido
correcto sin evento que un evento de un pedido inexistente.

### Locking optimista en DynamoDB

No hay locks pesimistas. `version` vive en el ítem y se incrementa con cada
transición:

```
UpdateItem:
  Key: {pk: "ORDER#<id>", sk: "META"}
  UpdateExpression: "SET #s = :new, updated_at = :ts, #v = #v + :one"
  ConditionExpression: "#s = :old"
```

La condición es sobre el **estado anterior**, no sobre la versión del cliente:
detecta la carrera que importa (dos transiciones simultáneas sobre el mismo
pedido) sin exigir read-modify-write en el cliente. Dos requests que intentan
`place` a la vez: el segundo recibe `types.ConditionalCheckFailedException` del
SDK, que `mapConditional` traduce a `storage.ErrConditionalFailure` y el servicio
a un 409.

---

## 7. Flujo de lectura con caché de dos niveles

```mermaid
flowchart TD
    A["GET /v1/orders/{id}"] --> B["OrderService.Get()"]
    B --> C{"¿reader configurado?"}
    C -->|no| DD["repo.Get(id)"]
    C -->|sí| L1{"L1: LRU<br/>in-process 2048"}
    L1 -->|hit| RET["OrderFromRecord"]
    L1 -->|miss| CB{"circuit breaker<br/>redis"}
    CB -->|open| MISS["degradar: ir al repo"]
    CB -->|closed| L2["Redis GET order:v1:id"]
    L2 -->|hit| WARM["calentar L1"] --> RET
    L2 -->|miss| DD2["repo.Get(id)"] --> SET["Redis SETEX ttl"] --> RET
    MISS --> DD
    DD --> RET2["Order"]
```

Invariante: **el caché nunca decide**. Un miss total va al repositorio; un Redis
caído devuelve `nil` y cae al repositorio. `transition()` invalida la clave
después de escribir, así que una lectura nunca sirve estado previo a una
transición confirmada.

El valor cacheado es el JSON de `Order.ToRecord()` — la misma forma que el ítem
de DynamoDB — así que hay una sola serialización que mantener.

---

## 8. Composición (composition root)

Un único punto construye el grafo de objetos y la variante se elige por entorno:

```mermaid
flowchart LR
    subgraph "ORDERFLOW_ENV=local|test"
        L["BuildLocal()"]
        L --> L1["InMemoryOrderRepository"]
        L --> L2["InMemoryCache"]
        L --> L3["TokenBucketLimiter"]
        L --> L4["InMemoryStatsRepository"]
        L --> L5["LogPublisher"]
    end

    subgraph "ORDERFLOW_ENV=staging|production"
        P["Build() con AWS"]
        P --> P1["DynamoRepository<br/>+ CircuitBreaker + RetryPolicy"]
        P --> P2["SQLProjection<br/>+ RDS Proxy"]
        P --> P3["RedisCache + RedisRateLimiter"]
        P --> P4["CachedOrderReader"]
    end
```

`Container.Close()` libera la conexión SQL y el cliente Redis; en local es un
no-op. El CLI lo cierra con `defer`.

---

## 9. Decisiones que se ven raras y no lo son

**`DELETE /v1/orders/{id}` devuelve 404 a propósito.** No es un TODO: borrar
pedidos rompe la auditoría. El endpoint existe para devolver un mensaje que apunta
a `POST /cancel`.

**`Reserve` no tiene endpoint.** Ese estado lo produce fulfilment, no la API
pública.

**El `Scan` del batch no usa un índice.** El lado de escritura está particionado
por `order_id`, así que no existe un índice por día. Añadir un GSI encarecería
cada escritura para servir a un job que corre una vez al día; el `Scan` se
restringe a un día para acotar los ítems examinados.

**El interceptor gRPC autentica en un solo punto.** Hay un `Authenticator`
unario y otro de stream que verifican el bearer y exigen `orders:read` antes de
llamar al servicer. El principal no se inyecta en el proto: el servicer sólo
necesita saber que la llamada está autorizada.
