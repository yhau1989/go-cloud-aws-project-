# Contratos de API

Dos superficies sobre la misma capa de servicio:

- **REST** — clientes externos y frontend. Síncrono, JSON, JWT.
- **gRPC** — servicios internos (fulfilment, reporting). Incluye streaming y
  lecturas en lote.

Ninguna regla de negocio vive aquí: ambas delegan en `OrderService`. Si una
transición cambia, cambia en un solo sitio y los dos contratos la reflejan. No hay
UI de API generada: este documento y el `.proto` son el contrato.

---

## 1. Autenticación y autorización

```mermaid
sequenceDiagram
    autonumber
    participant C as Cliente
    participant IdP as POST /v1/auth/token
    participant API as API
    participant MW as principal(permiso)

    C->>IdP: subject + role + api_key
    IdP-->>C: JWT HS256 {sub, role, scope, exp, aud, iss}
    C->>API: Authorization: Bearer jwt
    API->>MW: Verify() + Require()
    Note over MW: verifica firma, exp, nbf,<br/>aud, iss y que scope ⊆ RolePermissions[role]
    alt válido y con permiso
        MW-->>C: handler
    else token inválido o expirado
        MW-->>C: 401 unauthenticated
    else autenticado sin permiso
        MW-->>C: 403 permission_denied
    end
```

El JWT no se confía ciegamente: `TokenService.Verify` recalcula el conjunto de
scopes efectivo como `stated ∩ RolePermissions[role]` y **rechaza el token si no
coinciden**. Alguien que firme un token con `orders:admin` y `role=viewer` no
consigue nada: se rechaza en lugar de degradarse silenciosamente.

### Matriz de roles

| Permiso | `viewer` | `operator` | `admin` |
|---|:---:|:---:|:---:|
| `orders:read` | ✓ | ✓ | ✓ |
| `orders:write` | | ✓ | ✓ |
| `orders:transition` | | ✓ | ✓ |
| `orders:admin` | | | ✓ |

### Emisión de tokens (sólo no-producción)

`POST /v1/auth/token` con `{subject, role, api_key}`. Devuelve **201** con
`{access_token, token_type, expires_in}`. En producción responde 403. El
`api_key` se compara con el `ORDERFLOW_JWT_SECRET` usando comparación de tiempo
constante, no `==`.

---

## 2. REST

Base: `/v1`. Formato: JSON UTF-8. Cada handler declara el permiso que exige.

```mermaid
flowchart LR
    subgraph "Pedidos"
        R1["POST /v1/orders<br/>orders:write"]
        R2["GET /v1/orders/id<br/>orders:read"]
        R3["GET /v1/orders?customer_id=<br/>orders:read"]
        R4["POST /v1/orders/id/place<br/>orders:transition"]
        R5["POST /v1/orders/id/cancel<br/>orders:transition"]
        R6["POST /v1/orders/id/ship<br/>orders:transition"]
    end
    subgraph "Operación"
        R7["GET /health<br/>público"]
        R8["GET /health/live<br/>público"]
        R9["GET /health/ready<br/>público"]
        R10["GET /v1/stats/orders<br/>orders:read"]
    end
    subgraph "Auth"
        R11["POST /v1/auth/token<br/>no-producción"]
    end
```

### `POST /v1/orders`

```http
POST /v1/orders
Authorization: Bearer <jwt>
Content-Type: application/json

{
  "customer_id": "cust-42",
  "currency": "USD",
  "lines": [
    {"sku": "SKU-1", "quantity": 2, "unit_price": "19.99"},
    {"sku": "SKU-2", "quantity": 1, "unit_price": "5.50"}
  ]
}
```

`201 Created` con `Location: /v1/orders/<uuid>`:

```json
{
  "order_id": "5b0f1c1e-...",
  "customer_id": "cust-42",
  "status": "draft",
  "currency": "USD",
  "total_amount": "45.48",
  "lines": [
    {"sku": "SKU-1", "quantity": 2, "unit_price": "19.99", "currency": "USD"},
    {"sku": "SKU-2", "quantity": 1, "unit_price": "5.50", "currency": "USD"}
  ],
  "version": 2,
  "created_at": "2026-12-08T10:00:00Z",
  "updated_at": "2026-12-08T10:00:00Z"
}
```

`version` empieza en 0 y se incrementa con **cada mutación** (`AddLine` y cada
transición), por eso un pedido con dos líneas nace con versión 2.

Validaciones que devuelven 422 antes de tocar el almacén:

| Campo | Regla | Motivo |
|---|---|---|
| `customer_id` | 1–64, normalizado (NFKC, sin control chars, espacios colapsados) | Evita claves duplicadas por Unicode |
| `currency` | `USD` \| `EUR` \| `COP`; ausente → `USD` | Una sola representación |
| `sku` | `^[A-Z0-9][A-Z0-9\-]{1,63}$` | Un SKU en minúsculas es otro SKU |
| `quantity` | `1..10_000` | Acota el tamaño del ítem en DynamoDB |
| `unit_price` | decimal > 0, máximo 2 decimales | **`float` en el JSON se rechaza** |
| `lines` | máx. 200 | Límite de 400 KB por ítem en DynamoDB |
| campos extra | `DisallowUnknownFields` | Un typo no se ignora en silencio |

El 422 de validación no usa el sobre `details`, sino una lista por campo:

```json
{
  "code": "validation_error",
  "message": "request body or parameters failed validation",
  "errors": [{"field": "lines.0.unit_price", "message": "unit_price must be a decimal", "type": "invalid_value"}],
  "request_id": "9f2c1a7b8e4d4c1e9a3f5b6c7d8e9f01"
}
```

### `GET /v1/orders?customer_id=…&limit=…`

`limit` entre 1 y 200 (default 50; 422 fuera de rango). Devuelve el sobre con
metadatos:

```json
{
  "data": [ /* OrderResponse[] */ ],
  "meta": {"count": 3, "limit": 50, "next_cursor": null}
}
```

Lee de Aurora si la proyección está configurada — es la consulta para la que
existe el read model. En local (sin proyección) cae al repositorio.

### Transiciones

`place`, `cancel` y `ship` comparten forma: devuelven el `OrderResponse`
actualizado, o un error tipado.

```mermaid
sequenceDiagram
    participant C as Cliente
    participant API as API
    participant S as OrderService
    participant D as DynamoDB

    C->>API: POST /v1/orders/id/ship {carrier, tracking_code}
    API->>S: Ship(id, carrier, tracking_code)
    S->>D: GetItem
    D-->>S: Order(status=draft)
    S->>S: TransitionTo(shipped)
    Note over S: Transitions[draft] no contiene<br/>shipped → conflicto
    S-->>API: conflict(current=draft, target=shipped)
    API-->>C: 409 {"code":"conflict","details":{...}}
```

`cancel` acepta cuerpo opcional `{"reason": "..."}` (máx. 280 caracteres); sin
cuerpo funciona igual. `ship` exige `carrier` (1–64) y `tracking_code`
(`^[A-Za-z0-9\-]{4,64}$`).

### `GET /v1/stats/orders?since_days=N`

`since_days` entre 1 y 365 (default 7). Devuelve
`{since_days, by_status, total_orders}`. Con proyección lo responde
`CountByStatus` sobre `ix_orders_status_created`; sin ella, el repositorio.

### Salud

| Ruta | Uso | Respuesta |
|---|---|---|
| `/health` | liveness + estado de dependencias | `{status, version, checks}` |
| `/health/live` | sonda de contenedor | `{"status":"ok"}` |
| `/health/ready` | tráfico del ALB | 503 si el repositorio no está configurado |

`/health` y `/health/live` están **exentos** del rate limit; si el limiter
estuviera caído, la sonda también fallaría y el orquestador reiniciaría un
contenedor sano.

### Lo que la API no hace

- **No borra.** `DELETE /v1/orders/{id}` devuelve 404 con un mensaje que apunta a
  `POST /cancel`. Borrar rompería la auditoría.
- **No expone `reserved`.** Ese estado lo produce el servicio de fulfilment.
- **No devuelve campos internos.** `toOrderResponse` es explícito: `pk`, `sk`,
  `gsi1pk`, `gsi1sk` y `source` no pueden filtrarse aunque el dominio crezca (hay
  un test que lo comprueba).
- **No es idempotente en los POST.** Crear dos pedidos iguales es un caso real;
  el cliente que quiera evitar duplicados debe usar su propia clave.

---

## 3. gRPC

Contrato en `proto/orderflow/v1/orders.proto`, con stubs generados en
`gen/orderflow/v1`. Pensado para comunicación interna: menos overhead por
llamada, streaming y lectura en lote.

```mermaid
flowchart TB
    subgraph "OrderService"
        M1["GetOrder<br/>unary"]
        M2["BatchGetOrders<br/>unary"]
        M3["WatchOrders<br/>server-streaming"]
        M4["GetDailyStats<br/>unary"]
    end
    M1 --> S["OrderService"]
    M2 --> S
    M3 --> S
    M4 --> ST["StatsRepository"]
```

### Autenticación

Todas las RPC exigen `authorization: Bearer <jwt>` en metadata. Un
`Authenticator` unario y otro de stream verifican el token y exigen
`orders:read` antes de llamar al servicer; los errores se mapean en el mismo
interceptor. El principal no viaja al proto: el servicer sólo necesita saber que
la llamada está autorizada.

```mermaid
sequenceDiagram
    participant C as Cliente gRPC
    participant L as Logging
    participant A as Authenticator
    participant S as Servicer

    C->>L: GetOrder(order_id) + metadata
    L->>A: context
    A->>A: metadata authorization<br/>Verify() → Principal<br/>Require("orders:read")
    alt falta metadata o token inválido
        A-->>C: UNAUTHENTICATED
    end
    alt sin permiso
        A-->>C: PERMISSION_DENIED
    end
    A->>S: (request, context autenticado)
    S-->>L: Order
    L-->>C: respuesta
```

### Reglas por RPC

**`BatchGetOrders`** — límite doble: `page_size` por defecto 200 y
`len(order_ids) <= page_size`, con techo duro 200. No existe página implícita;
si pides 500 ids sin subir `page_size`, es `INVALID_ARGUMENT`. Los ids
inexistentes **no** son error: van en `missing_ids`.

**`WatchOrders`** — server-streaming. Filtra por `customer_id` (obligatorio) y
opcionalmente por `since_status`. Deduplica con `{order_id}:{status}` para no
repetir eventos entre polls (cada 5 s) y termina cuando el cliente cierra el
contexto.

**`GetDailyStats`** — valida la fecha ISO-8601 (`YYYY-MM-DD`); vacía significa
hoy. Responde `orders_by_status` y `revenue_by_currency` (USD, formateado con
precisión fija para que un decimal no llegue en notación científica).

**Límites de mensaje** — 4 MiB de recepción y envío; keepalive de 30 s.

### Códigos

| Situación | gRPC status |
|---|---|
| UUID mal formado / payload inválido | `INVALID_ARGUMENT` |
| Pedido inexistente | `NOT_FOUND` |
| Transición ilegal / conflicto | `ABORTED` |
| Sin token o token inválido | `UNAUTHENTICATED` |
| Sin permiso | `PERMISSION_DENIED` |
| Rate limit | `RESOURCE_EXHAUSTED` |
| `stats` no configurado / dependencia caída | `UNAVAILABLE` |
| cualquier otro error | `INTERNAL` |

El mapeo ocurre en `mapError`, leyendo el `Code` del error de dominio
(`domain.Code`), no el mensaje. Los códigos de transporte viven sólo en los
adaptadores: `internal/api/errors.go` para REST e
`internal/grpcapi/interceptors.go` para gRPC.

---

## 4. Convenciones comunes

**`x-request-id`.** Se acepta del cliente o se genera. Se devuelve en toda
respuesta, incluidos los errores, y aparece en cada línea de log. Un 500 siempre
se puede correlacionar con su traza.

**`Server-Timing`.** `app;dur=<ms>` en cada respuesta: permite medir la latencia
del servidor sin instrumentar el cliente.

**`X-RateLimit-Remaining`.** Se devuelve en las respuestas que pasan el limiter.
Un 429 incluye `Retry-After` y `details.retry_after_ms`.

**Idempotencia.** Sólo la ingesta por S3 es idempotente de forma explícita (por
marcador `etag`). Los `POST` de la API no lo son a propósito.

**Versionado.** La ruta lleva `/v1`. `order:v1:` en Redis permite cambiar la
forma serializada sin invalidar el caché existente.
