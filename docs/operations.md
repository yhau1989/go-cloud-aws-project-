# Operación

Cómo se levanta el binario, cómo se configura, qué se rompe y qué hacer cuando se
rompe. Este documento describe el estado **actual** del código Go, incluidas las
partes que aún no existen.

---

## 1. Topología de despliegue

El binario está pensado para correr en ECS Fargate (API, gRPC y batch) y como
handler de una Lambda (ingesta). La infraestructura como código no está incluida
en este repositorio; esta es la topología objetivo:

```mermaid
flowchart TB
    subgraph "Internet"
        U["Clientes"]
    end

    subgraph "VPC 10.40.0.0/16"
        subgraph "Subredes públicas"
            ALB["ALB<br/>HTTPS 443 · ACM"]
            NAT["NAT Gateway"]
        end

        subgraph "Subredes privadas"
            subgraph "ECS Fargate"
                API["api task<br/>ARM64 · 8080"]
                BAT["batch task<br/>efímero"]
            end
            LAM["ingest Lambda"]
            RED["ElastiCache Redis<br/>TLS · 1 nodo"]
            PROXY["RDS Proxy"]
            AUR["Aurora Serverless v2"]
        end

        DDB["DynamoDB<br/>orderflow-orders"]
        S3I[("S3 ingest")]
        S3L[("S3 ALB logs")]
        SM["Secrets Manager<br/>JWT"]
        CW["CloudWatch Logs"]
    end

    U -->|443| ALB
    ALB -->|8080| API
    API --> RED
    API --> PROXY --> AUR
    API --> DDB
    API --> SM
    API --> CW
    S3I -->|"notificación"| LAM
    LAM --> DDB
    EB["EventBridge"] --> BAT
    BAT --> DDB
    BAT --> AUR
```

### Zonas de seguridad

- El ALB es lo único con IP pública. Las tareas viven en subredes privadas sin
  `assign_public_ip`; salen por NAT.
- La tarea de API debería correr como no-root con `readonlyRootFilesystem` y sin
  capabilities: un RCE no puede escribir en disco ni escalar privilegios.
- S3 de ingesta: bloqueo público total + política que sólo permite `PutObject`
  al rol de escritura y `GetObject` a la Lambda.

---

## 2. Modos y variables de entorno

```mermaid
flowchart LR
    ENV{"ORDERFLOW_ENV"} -->|"local · test"| L["BuildLocal()<br/>memoria"]
    ENV -->|"staging · production"| A["Build()<br/>DynamoDB + Aurora + Redis"]
```

| Variable | Default | Notas |
|---|---|---|
| `ORDERFLOW_ENV` | `local` | `local`, `test`, `staging`, `production` |
| `ORDERFLOW_DEBUG` | `false` | Nivel de log |
| `ORDERFLOW_JWT_SECRET` | — | **Obligatorio**, mínimo 16 caracteres |
| `ORDERFLOW_JWT_ISSUER` | `orderflow` | Se valida al verificar |
| `ORDERFLOW_JWT_AUDIENCE` | `orderflow-api` | Se valida al verificar |
| `ORDERFLOW_JWT_TTL_SECONDS` | `3600` | |
| `ORDERFLOW_RATE_LIMIT_RPS` | `50` | > 0 |
| `ORDERFLOW_RATE_LIMIT_BURST` | `100` | ≥ 1 |
| `ORDERFLOW_AWS_REGION` | `us-east-1` | |
| `ORDERFLOW_DYNAMO_TABLE` | `orderflow-orders` | |
| `ORDERFLOW_DYNAMO_ENDPOINT_URL` | — | Para DynamoDB Local |
| `ORDERFLOW_DB_URL` | `mysql://orderflow:orderflow@127.0.0.1:3306/orderflow` | Un DSN nativo de `go-sql-driver` se pasa sin tocar |
| `ORDERFLOW_DB_POOL_SIZE` | `5` | |
| `ORDERFLOW_DB_POOL_RECYCLE_SECONDS` | `1800` | |
| `ORDERFLOW_REDIS_URL` | `redis://127.0.0.1:6379/0` | `rediss://` para TLS |
| `ORDERFLOW_CACHE_TTL_SECONDS` | `60` | |
| `ORDERFLOW_INGEST_BUCKET` | `orderflow-ingest` | Bucket por defecto para el batch/output |
| `ORDERFLOW_DLQ_BUCKET` | — | Destino de rechazos; vacío usa el bucket de origen |
| `ORDERFLOW_RAW_PREFIX` | `raw/` | |
| `ORDERFLOW_BATCH_OUTPUT_PREFIX` | `aggregates/` | |

En `production`, `POST /v1/auth/token` responde 403 y los tokens deben venir de un
IdP real.

### Contenedor

El binario es único: los roles se eligen con el subcomando. El `go.mod` declara
Go 1.26. El Dockerfile no está en este repositorio — se construye en el pipeline
de despliegue —, así que el siguiente es el objetivo, no un artefacto incluido.

```mermaid
flowchart LR
    B["builder<br/>golang:1.26<br/>go build"] --> R["runtime<br/>distroless / scratch<br/>usuario no-root"]
    R --> A["orderflow api<br/>:8080"]
    R --> G["orderflow grpc<br/>:50051"]
    R --> B2["orderflow aggregate"]
    R --> L["orderflow ingest"]
```

---

## 3. Arranque local

Sin dependencias externas, con almacenes en memoria:

```bash
export ORDERFLOW_ENV=local
export ORDERFLOW_JWT_SECRET=$(openssl rand -hex 32)
go run ./cmd/orderflow api --port 8080
```

En otra terminal:

```bash
TOKEN=$(curl -s -X POST localhost:8080/v1/auth/token \
  -H 'content-type: application/json' \
  -d "{\"subject\":\"dev\",\"role\":\"admin\",\"api_key\":\"$ORDERFLOW_JWT_SECRET\"}" \
  | sed -n 's/.*"access_token":"\([^"]*\)".*/\1/p')

curl -s localhost:8080/v1/orders -H "authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' \
  -d '{"customer_id":"cust-1","currency":"USD","lines":[{"sku":"SKU-1","quantity":2,"unit_price":"19.99"}]}'
```

Para probar contra almacenes reales: `ORDERFLOW_ENV=staging` con
`ORDERFLOW_DYNAMO_ENDPOINT_URL` apuntando a DynamoDB Local, un MySQL local y un
Redis local.

### CLI

| Comando | Qué hace |
|---|---|
| `orderflow api --port 8080` | Servidor REST con graceful shutdown |
| `orderflow grpc --port 50051` | Servidor gRPC con interceptores |
| `orderflow aggregate --day 2026-12-07` | Agrega un día y escribe summary + stats |
| `orderflow ingest --event event.json` | Procesa un evento S3 (o `-` para stdin) |
| `orderflow version` | Versión del binario |

---

## 4. SLOs y qué se mide

| Señal | Objetivo | Dónde se ve |
|---|---|---|
| Disponibilidad API | 99.9% mensual | ALB `HTTPCode_Target_5XX_Count` |
| Latencia p50 | < 30 ms | `Server-Timing: app;dur=` |
| Latencia p99 | < 250 ms | `Server-Timing` |
| Errores de cliente | < 5% | ALB 4XX |
| Ingesta: registros rechazados | < 0.1% | `Result.objects[].rejected` en la respuesta |
| Batch: completado antes de 06:30 UTC | 100% | EventBridge + CloudWatch |
| Caché hit ratio L1 | > 60% | `LRUCache.HitRatio()` |

Los logs son JSON (`slog`) con `request_id`, `method`, `path`, `status` y
`duration_ms`; las llamadas gRPC registran `method`, `duration_ms` y `code`.

### Lo que hoy no existe

Documentado a propósito para que no se asuma:

- **No hay Terraform ni Dockerfile en este repositorio.** La topología de §1 es
  el destino de despliegue, no un artefacto incluido.
- **No hay autoscaling.** El número de tareas es fijo.
- **No hay alarmas de CloudWatch.** Los log groups existen; las alarmas no.
- **No hay UI de API generada.** Los contratos están en [api.md](./api.md) y en
  el `.proto`; el binario sólo sirve JSON y gRPC.
- **No hay entrypoint `lambda.Start`.** El handler de ingesta está implementado y
  testeado; para desplegarlo en Lambda hay que envolver `Handler.Handle` con
  `aws-lambda-go`, que es una línea.
- **Un solo nodo Redis.** Sin réplica ni failover automático. El sistema degrada
  correctamente (ver §5), pero no hay HA.

---

## 5. Modos de fallo

Cada fila es un escenario probado o razonado, con su comportamiento observable.

```mermaid
flowchart TD
    A["Fallo"] --> B{"¿cuál?"}
    B -->|Redis| C["breaker abre<br/>caché y límite → local"]
    B -->|Aurora| D["lecturas de lista<br/>y stats fallan 503"]
    B -->|DynamoDB| E["todo falla 503<br/>no hay fuente de verdad"]
    B -->|ingesta| F["S3 reintenta<br/>sin marcador → reprocesa"]

    C --> C1["Escrituras siguen OK<br/>Latencia de lectura sube"]
    D --> D1["Escrituras siguen OK<br/>proyección se reconcilia luego"]
    E --> E1["Degradación total"]
    F --> F1["Idempotencia protege"]
```

| Fallo | Efecto en la API | Recuperación |
|---|---|---|
| Redis caído | Rate limit pasa a local por instancia (límite efectivo ×N); caché se salta | Automática al volver; breaker cierra tras éxito |
| Aurora caído | `GET /v1/orders?customer_id=` y `/v1/stats` → 503; escrituras OK | Las escrituras se guardan; reparar después con `ReconcileProjection` sobre los ids afectados |
| DynamoDB caído | Todo → 503 | No hay degradación posible; es la fuente de verdad |
| JWT secret rotado sin desplegar | Todos los tokens → 401 | Redeploy con el secreto nuevo |
| Ingesta timeout | S3 reintenta; sin marcador reprocesa el objeto | Idempotente, no duplica |
| Batch falla | Datos del día faltan en Aurora | Re-ejecutar `aggregate --day` (ojo: upsert aditivo) |

### El caso Redis en detalle

```mermaid
sequenceDiagram
    participant API
    participant CB as CircuitBreaker(redis)
    participant R as Redis
    participant L as TokenBucketLimiter local
    participant D as DynamoDB

    R--xCB: timeout
    CB->>CB: failures++
    Note over CB: tras 5 fallos → open
    API->>CB: Allow(key)
    CB-->>API: CircuitOpen (rápido)
    API->>L: fallback local
    L-->>API: decisión
    Note over API: el límite ahora es por-instancia,<br/>no global
```

Consecuencia honesta: durante una caída de Redis, el límite global de 50 rps pasa
a ser 50 rps **por tarea**. Con 4 tareas son 200 rps efectivos. Es peor que el
límite global, pero mejor que rechazar todo el tráfico.

---

## 6. Runbook

**La API devuelve 503 en todo.**
1. `curl -s localhost:8080/health | jq` → mira `checks`.
2. Si `orders_store` falla: revisa DynamoDB (capacidad, throttling, permisos).
3. Si es Aurora: el proxy no resuelve o el secreto cambió. Revisa `ORDERFLOW_DB_URL`.

**Latencia alta sin errores.**
1. `Server-Timing` en la respuesta separa el tiempo de app.
2. Si sube con Redis sano: probablemente misses de caché. Mira `HitRatio()`.
3. Si el breaker de Redis está abierto, cada lectura va a DynamoDB.

**S3 acumula objetos sin procesar.**
1. Revisa los logs de la función de ingesta.
2. Si hay `record limit exceeded`: el fichero supera 1M de líneas. Pártelo.
3. Si hay timeouts: sube el timeout o reduce el tamaño de los ficheros.

**El batch no escribió los agregados.**
1. Mira el log del task.
2. Re-lanza manualmente: `orderflow aggregate --day 2026-12-07`.
3. Verifica `order_daily_stats` para ese día. **Re-ejecutar dos veces sin limpiar
   duplica**, porque el upsert es aditivo.

**Token inválido en todos los clientes.**
`iss`/`aud` deben coincidir con `orderflow`/`orderflow-api`. Un token de otro
servicio se rechaza a propósito.

---

## 7. Verificación

```bash
gofmt -l . && go build ./... && go vet ./... && go test -race -count=1 ./...
```

Los doce paquetes de `internal/` con lógica tienen tests unitarios; `awsx` (un
adaptador fino sobre el SDK de S3) y `version` (una constante) no, y por eso
aparecen como `[no test files]`. Ninguno duerme: los relojes (`patterns.Clock`),
el RNG, el `Sleep` del retry y los clientes externos (DynamoDB, S3, Redis, SQL)
son parámetros o interfaces. `internal/storage` corre SQL real contra SQLite para
el mismo código que en producción habla MySQL.

Lo que los tests no cubren, y por tanto queda como verificación manual:

- El adapter real de DynamoDB y el de Redis contra un servicio vivo.
- El despliegue en ECS/Lambda y el ALB.
- La rotación de secretos.

Para un smoke test local del binario:

```bash
ORDERFLOW_ENV=local ORDERFLOW_JWT_SECRET=$(openssl rand -hex 32) \
  go run ./cmd/orderflow api --port 8080
```

y desde otra terminal, contra `POST /v1/auth/token` → `POST /v1/orders` →
`/place` → `/cancel`, comprobando que `DELETE` devuelve 404 y que `/health/ready`
reporta `orders_store: ok`.
