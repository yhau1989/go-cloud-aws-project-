# Resiliencia y algoritmos

Cuatro mecanismos sostienen el comportamiento bajo fallo. Cada uno tiene una
propiedad medible y relojes/RNG inyectables, así que los tests no duermen.

| Mecanismo | Archivo | Propiedad que garantiza |
|---|---|---|
| Circuit breaker | `internal/patterns/circuitbreaker.go` | Deja de llamar a un dependiente caído |
| Retry con jitter | `internal/patterns/resilience.go` | Reintenta sin sincronizar la manada |
| Token bucket | `internal/patterns/ratelimit.go` | Acota QPS con O(1) por clave |
| LRU | `internal/patterns/structures.go` | L1 acotado en memoria, O(1) por operación |

---

## 1. Circuit breaker

Tres estados. La transición `open → half_open` no ocurre en un temporizador
activo: se evalúa perezosamente en la siguiente llamada, comparando el reloj. Sin
goroutine de fondo, sin `time.Timer`.

```mermaid
stateDiagram-v2
    [*] --> closed

    closed --> closed: éxito<br/>failures = 0
    closed --> open: failures >= threshold

    open --> open: llamada → CircuitOpen
    open --> half_open: ahora − opened_at >= recovery_timeout

    half_open --> closed: éxito
    half_open --> open: cualquier fallo
    half_open --> half_open: inflight < half_open_max_calls

    note right of open
        Falla rápido sin tocar
        el dependiente. Se ahorra
        el timeout de conexión.
    end note

    note right of half_open
        Deja pasar como máximo
        half_open_max_calls
        pruebas concurrentes.
    end note
```

**Por qué el contador de half-open.** Sin límite, cuando el breaker pasa a
`half_open` y llegan 500 requests, los 500 prueban el dependiente caído a la vez
y le devuelven la carga que se quería evitar. El contador permite una prueba y
rechaza el resto con `CircuitOpenError`.

**Configuración por defecto:** `FailureThreshold=5`, `RecoveryTimeout=30 s`,
`HalfOpenMaxCalls=1`. El reloj es inyectable; en producción se usa `time.Now`,
que en Go incluye lectura monotónica, así que un salto de NTP no abre ni cierra
el breaker.

**Dónde se usa:** Redis (caché y rate limit), DynamoDB y Aurora. Si el breaker de
Redis está abierto, `RedisCache.Get` devuelve `("", false, nil)` y la lectura cae
al repositorio — degradación, no error.

---

## 2. Retry con backoff y full jitter

```mermaid
flowchart TD
    A["intento = 1"] --> B["intentar fn()"]
    B -->|éxito| C["return"]
    B -->|"error retryable"| D{"intento == attempts?"}
    D -->|sí| E["RetryExhaustedError(attempts, last)"]
    D -->|no| F["delay = uniform(0, min(max, base·2^(n−1)))"]
    F --> G["sleep con contexto"]
    G --> H["intento += 1"]
    H --> B
```

La fórmula es **full jitter**, no igual jitter:

```
delay = uniform(0, min(max_delay, base_delay * 2^(attempt-1)))
```

Con igual jitter (`cap/2 + random(0, cap/2)`) cien clientes que fallan en el mismo
segundo reintentan en torno al mismo instante. Con full jitter se reparten por
todo el intervalo `[0, cap]`, que es lo que rompe el pico.

El generador se crea **por llamada**, no por política: una semilla fija o
compartida haría que todos los procesos recorrieran la misma secuencia y
volvieran a sincronizarse. Hay un test que comprueba que dos llamadas seguidas
no producen los mismos tiempos de espera.

`RetryExhaustedError` conserva `Attempts` y `Last`, y envuelve el error original
con `Unwrap` para no perder la traza. El `Sleep` es inyectable, así que los tests
no pagan el backoff.

**Configuración:** no hay una política global. Cada adaptador declara la suya,
porque el coste de un reintento no es el mismo en DynamoDB que en Aurora. El
repositorio DynamoDB usa 3 intentos, base 20 ms y techo 500 ms.

**Qué se reintenta:** `DefaultRetryable` reintenta cualquier error que implemente
`net.Error` (timeouts y resets de conexión) y descarta antes el contexto
cancelado/vencido y todo `domain.Error`. Los errores de dominio nunca se
reintentan.

Ojo con el reparto de responsabilidades: un `ThrottlingException` del SDK **no**
implementa `net.Error`, así que no lo reintenta esta política sino el propio SDK,
que por defecto usa `RetryMode` estándar con hasta 3 intentos. La política de la
aplicación cubre lo que el SDK no ve: el fallo de transporte por debajo. En
particular, `ErrConditionalFailure` **no** se reintenta en ningún nivel: es una
respuesta correcta del sistema, no un fallo transitorio.

**Dónde se usa:** llamadas a DynamoDB y a Aurora. Nunca alrededor del rate
limiter — reintentar un 429 es exactamente lo contrario de lo que se quiere.

---

## 3. Token bucket

Estado por clave: `tokens` y `updated`. La recarga es **perezosa**: no hay
temporizador que rellene buckets; se calcula al llegar la petición.

```mermaid
flowchart TD
    A["Allow(key, cost=1)"] --> B["now = clock()"]
    B --> C{"¿bucket existe?"}
    C -->|no| D["tokens = burst"]
    C -->|sí| E["tokens = min(burst,<br/>tokens + (now − ts)·rate)"]
    D --> F
    E --> F{"tokens >= cost?"}
    F -->|sí| G["tokens −= cost<br/>allowed, remaining = int(tokens)"]
    F -->|no| H["deficit = cost − tokens<br/>retry_ms = int(deficit/rate·1000) + 1<br/>denied, remaining = 0"]
```

**Complejidad:** O(1) tiempo y memoria por clave. No hay barrido de fondo: al
pasar de 1 000 claves, cada `Allow` que tiene éxito elimina primero los buckets
inactivos de los últimos 10 minutos. Es un barrido oportunista, no un
temporizador.

**Inmunidad al reloj de pared.** En producción el reloj es `time.Now`, que lleva
lectura monotónica; además `elapsed` sólo se aplica si es positivo, evitando
tokens negativos tras un salto de NTP.

**Distribuido vs local.** En producción la decisión la toma un script Lua en Redis
(una sola ida y vuelta, atómica entre instancias). El `TokenBucketLimiter` en
proceso es el fallback y el modo local.

```mermaid
flowchart LR
    A["RateLimit middleware"] --> B{"¿limiter?"}
    B -->|Redis| C["Lua EVAL<br/>atómico"]
    B -->|local| D["TokenBucketLimiter<br/>en proceso"]
    C -->|"Redis caído"| D
    D --> E["Decision<br/>allowed, remaining, retry_after_ms"]
```

---

## 4. LRU como L1

`container/list` + `map` con `MoveToFront` en hit y expulsión del fondo al
exceder la capacidad. Todas las operaciones son O(1).

```mermaid
flowchart LR
    A["Get(k)"] --> B{"¿está?"}
    B -->|no| C["misses += 1"] --> R["zero, false"]
    B -->|sí| D["MoveToFront(k)<br/>hits += 1"] --> E["valor"]
    F["Put(k,v)"] --> G["si existe: MoveToFront"]
    G --> H["asignar"]
    H --> I{"len > capacity?"}
    I -->|sí| J["Remove(back)"]
```

`HitRatio()` está expuesta para poder publicarla como métrica; sin ella no hay
forma de saber si el L1 aporta algo o sólo añade memoria.

---

## 5. Cómo se combinan

En una lectura real, la pila de resiliencia se recorre en este orden:

```mermaid
flowchart TD
    A["lectura de pedido"] --> B["L1 LRU"]
    B -->|hit| G
    B -->|miss| C["Circuit breaker (Redis)"]
    C -->|open| D["miss silencioso:<br/>se carga del repositorio"]
    C -->|closed| E["Redis GET"]
    E -->|falla tras N| F["abrir breaker"]
    E -->|hit| G["calentar L1"]
    D --> H["DynamoDB: RetryPolicy + breaker"]
    H --> I["éxito"]
```

Un Redis caído no es un error para `RedisCache.Get`: devuelve *miss* y marca el
caché como `Degraded()`, que es lo que `/health/ready` reporta. El error sólo se
propaga en `Incr`, donde tragarlo significaría conceder cuota sin control.

Y en una escritura:

```mermaid
flowchart LR
    A["transición"] --> B["DynamoDB UpdateItem"]
    B -->|"ConditionalCheckFailedException<br/>→ ErrConditionalFailure"| C["conflict 409<br/>(no reintentar)"]
    B -->|"throttle / timeout"| D["RetryPolicy"]
    D -->|agotado| E["dependency_unavailable 503"]
    B -->|ok| F["invalidar L1 + Redis"]
```

La distinción crítica: **un conflicto no se reintenta**. El SDK devuelve
`types.ConditionalCheckFailedException` y el repositorio lo normaliza a
`ErrConditionalFailure`, que queda fuera de `DefaultRetryable`: es una respuesta
correcta del sistema, no un fallo transitorio, y reintentarlo escribiría el estado
equivocado.

---

## 6. Verificación

Cada mecanismo tiene tests unitarios en el mismo paquete, con reloj y RNG
inyectados, así que la suite no duerme. Además, `internal/storage`,
`internal/service`, `internal/api`, `internal/grpcapi`, `internal/batch` e
`internal/ingest` los ejercitan a través de los adaptadores: breaker y retry en
el repositorio, degradación de caché en el reader y rate limit en el middleware.

```sh
go test ./...
```

Cubierto: apertura y recuperación del breaker (incluido el conteo de pánicos),
techo y agotamiento del retry, recarga y tope del token bucket, y orden de
expulsión del LRU.
