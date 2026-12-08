# Documentación

`orderflow` (Go) es un backend de ingesta y procesamiento de pedidos. Expone dos
front doors — **REST** para clientes síncronos y **gRPC** para servicios internos
— sobre una misma capa de servicio, con **DynamoDB** como fuente de verdad, un
**read model en Aurora MySQL**, **Redis** para caché y rate limiting, y dos
pipelines de datos: **S3 → ingesta** y **agregación diaria**.

Estos documentos explican **cómo funciona y por qué está hecho así**, no sólo qué
archivos existen.

| Documento | Qué responde |
|---|---|
| [architecture.md](./architecture.md) | Cómo encajan las piezas: capas, ciclo de una petición, máquina de estados, consistencia |
| [data-model.md](./data-model.md) | Cómo se guardan los datos: tabla única de DynamoDB, esquema de Aurora, dinero, TTLs |
| [api.md](./api.md) | Contratos REST y gRPC, validaciones, roles, códigos de error |
| [pipelines.md](./pipelines.md) | Ingesta por S3 y agregación diaria: streaming, idempotencia, límites |
| [resilience.md](./resilience.md) | Circuit breaker, retry con jitter, token bucket, LRU |
| [operations.md](./operations.md) | Modos de ejecución, variables de entorno, modos de fallo y runbook |

## Recorrido sugerido

Si vienes de cero, este orden da el contexto en el que cada pieza tiene sentido:

1. **[Architecture §1](./architecture.md#1-vista-de-contenedores)** — el dibujo
   grande: procesos, almacenes y la regla de qué es fuente de verdad.
2. **[Architecture §5](./architecture.md#5-máquina-de-estados-del-pedido)** — el
   dominio. Cinco estados, seis transiciones; todo lo demás es un 409.
3. **[Data model §1](./data-model.md#1-dynamodb-una-sola-tabla)** — por qué una
   sola tabla y no una por entidad.
4. **[Pipelines](./pipelines.md)** — el camino de los datos masivos, donde están
   los límites duros.
5. **[Resilience](./resilience.md)** — qué pasa cuando algo se cae.
6. **[Operations §5](./operations.md#5-modos-de-fallo)** — la tabla de fallos y su
   efecto observable.

## Convención de los diagramas

Todos son [Mermaid](https://mermaid.js.org/) y se renderizan en GitHub, GitLab y
la mayoría de editores. En VS Code: extensión *Markdown Preview Mermaid Support*.
Si un diagrama no se ve, el problema es el render del cliente, no el documento:
el código está en el bloque de código `mermaid` de cada diagrama.

## Cómo mantener estos documentos

La regla es que un cambio de comportamiento obliga a tocar el documento en el
mismo commit:

| Si cambias… | Actualiza |
|---|---|
| Una transición de estado | `architecture.md` §5 y `api.md` §2 |
| Una ruta, un RPC o un campo del proto | `api.md` §2 / §3 |
| Una firma pública (handler, puerto, adaptador) | El documento que la cita; si no lo cita, no lo inventes allí |
| Un atributo de DynamoDB o una tabla de Aurora | `data-model.md` |
| Un límite de ingesta o de batch | `pipelines.md` §4 |
| Un umbral de breaker/retry/rate limit | `resilience.md` |
| Un código de error nuevo | `architecture.md` §3 (tabla) y `api.md` §3 |
| Un modo de ejecución o variable de entorno | `operations.md` |

Los números de esta documentación son los del código Go, no aspiraciones. Si
`DefaultBreakerConfig` cambia en `internal/patterns/circuitbreaker.go`, aquí
también.

Los documentos no citan código que no exista: cada nombre de función, constante y
ruta de archivo que aparece aquí se puede abrir en el repositorio. Si borras una
función, borra también lo que la documentación le atribuya.
