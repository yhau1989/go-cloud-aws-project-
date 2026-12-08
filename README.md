# OrderFlow

Backend de pedidos, escrito en Go. Una capa de servicio alimenta dos front
doors — **REST** para clientes síncronos y **gRPC** para servicios internos —
sobre **DynamoDB** como fuente de verdad, con un read model en **Aurora MySQL**,
**Redis** para caché y rate limiting, y dos pipelines de datos: ingestión desde
**S3** y agregación diaria.

```mermaid
flowchart LR
    subgraph Clientes
        WEB["Web / App"]
        SVC["Servicios internos"]
        UP["ERP / OMS"]
    end

    subgraph "orderflow"
        API["api :8080<br/>REST"]
        GRPC["grpc :50051"]
        BATCH["aggregate"]
        ING["ingest"]
    end

    DDB[("DynamoDB<br/>write of record")]
    AUR[("Aurora MySQL<br/>read model")]
    RED[("Redis<br/>cache + rate limit")]
    S3[("S3<br/>raw + aggregates")]

    WEB --> API
    SVC --> GRPC
    UP -->|"NDJSON"| S3
    S3 --> ING

    API --> DDB
    API --> RED
    API --> AUR
    GRPC --> DDB
    GRPC --> AUR
    ING --> DDB
    BATCH --> DDB
    BATCH --> AUR
    BATCH --> S3
```

## Documentación

| Documento | Qué responde |
|---|---|
| [docs/architecture.md](./docs/architecture.md) | Capas, ciclo de una petición, máquina de estados, consistencia |
| [docs/data-model.md](./docs/data-model.md) | Tabla única de DynamoDB, esquema de Aurora, dinero, TTLs |
| [docs/api.md](./docs/api.md) | Contratos REST y gRPC, validaciones, roles, errores |
| [docs/pipelines.md](./docs/pipelines.md) | Ingesta por S3 y agregación diaria, idempotencia y límites |
| [docs/resilience.md](./docs/resilience.md) | Breaker, retry con jitter, token bucket, LRU |
| [docs/operations.md](./docs/operations.md) | Configuración, modos de fallo y runbook |

Los diagramas son Mermaid y se renderizan en GitHub, GitLab y la mayoría de
editores.

## Layout

| Paquete | Responsabilidad |
|---|---|
| `internal/domain` | Agregado `Order`, dinero, eventos, enums, errores, puertos |
| `internal/patterns` | Circuit breaker, retry, token bucket, LRU |
| `internal/security` | Tokens JWT, RBAC (`RolePermissions`), `Fingerprint` y `NormaliseText` |
| `internal/config` | Settings desde `ORDERFLOW_*` |
| `internal/conv` | Coerción de valores sueltos (JSON, atributos DynamoDB) a tipos del dominio |
| `internal/storage` | DynamoDB (+ fake), MySQL, Redis, adaptadores en memoria |
| `internal/awsx` | Adaptadores AWS fuera de `storage` (S3 de ingesta y de batch) |
| `internal/service` | Casos de uso: create, get, list, place, cancel, ship |
| `internal/api` | Handlers REST, schemas, auth, middleware |
| `internal/grpcapi` | Servicer gRPC e interceptores |
| `internal/batch` | Scan diario → agregados → S3 + Aurora |
| `internal/ingest` | Evento S3, validación NDJSON y escritura por lotes |
| `internal/container` | Composition root |
| `internal/version` | Identificador de versión de `/health` y gRPC |
| `gen/orderflow/v1` | Stubs protobuf/gRPC generados |
| `cmd/orderflow` | Binario único con los subcomandos `api`, `grpc`, `aggregate`, `ingest` |

## Arranque local

```sh
export ORDERFLOW_ENV=local
export ORDERFLOW_JWT_SECRET=$(openssl rand -hex 32)
go run ./cmd/orderflow api --port 8080
```

```sh
go run ./cmd/orderflow grpc --port 50051
go run ./cmd/orderflow aggregate --day 2026-12-07
go run ./cmd/orderflow ingest --event event.json
```

`ingest` recibe una notificación `ObjectCreated` de S3, no el NDJSON: el cuerpo
del objeto lo lee desde el bucket. El mínimo que necesita es:

```json
{
  "Records": [
    {
      "s3": {
        "bucket": {"name": "orderflow-ingest"},
        "object": {"key": "raw/drop.ndjson", "eTag": "\"etag-1\""}
      }
    }
  ]
}
```

`ORDERFLOW_ENV=local|test` usa adaptadores en memoria; cualquier otro entorno usa
DynamoDB, Aurora y Redis. La `key` se unescapea (`url.QueryUnescape`) y al `eTag`
se le quitan las comillas antes de usarlo, porque el marcador de idempotencia se
construye con ambos. Ver [operations.md](./docs/operations.md).

## Tests

```sh
go test ./...
```

Doce de los catorce paquetes de `internal/` tienen tests unitarios, sin
`time.Sleep` en ninguno: los relojes, el RNG y los clientes externos son
parámetros. Las excepciones son `internal/awsx` e `internal/version`: el primero
es un adaptador fino sobre el SDK de S3 y el segundo una constante. La
comprobación completa, que conviene correr antes de cada commit:

```sh
gofmt -l . && go build ./... && go vet ./... && go test -race -count=1 ./...
```

Los stubs se generan desde `proto/orderflow/v1/orders.proto`:

```sh
protoc --go_out=gen --go_opt=module=github.com/samuel/orderflow \
       --go-grpc_out=gen --go-grpc_opt=module=github.com/samuel/orderflow \
       proto/orderflow/v1/orders.proto
```
