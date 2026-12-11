# CONTRATOS.md — UniChat (Chat Distribuido y Microservicios)

Documento de contratos técnicos **reales y verificados** contra la implementación actual en `unichat/` y `docker-compose.yml`.

---

## 1. Stack real y decisiones de arquitectura

- **Lenguaje de servicios backend (100 % Go):** **Go 1.23** (`CGO_ENABLED=0`, módulo único `unichat/`) para los 7 servicios propios: `api-gateway` (×2), `ms-usuarios` (×2), `ms-salas` (×1), `ms-historial` (×1), `chat-server` (×3), `worker-notificaciones` (×1) y `sistema-externo` (×1). No se usa Java ni Spring Boot.
- **Cliente web:** `web-cliente` (`nginx:1.27-alpine` + HTML/CSS/JS vanilla en `unichat/web-cliente/index.html`, sin npm ni frameworks).
- **Balanceo externo y descubrimiento:** **HAProxy 2.9** (`haproxy:2.9-alpine`) delante de 2 instancias de `api-gateway` usando `resolvers docker` (`127.0.0.11:53`) y upstreams fijos configurados por variables de entorno. **No hay Consul ni Eureka** en el despliegue (`shared/consul/cliente.go` no se utiliza).
- **Brokers y persistencia:**
  - **Redis 7** (`redis:7-alpine`): contenedor independiente como broker Pub/Sub, almacén efímero TTL (`presence:*`, `typing:*`) e idempotencia corta (`worker:dedup:*`, `externo:evento:*`).
  - **RabbitMQ 3** (`rabbitmq:3-management`): exchange fanout durable + colas durables con ACK manual y DLQ.
  - **PostgreSQL 16** (`postgres:16-alpine`): 3 contenedores independientes con `tmpfs` en RAM (uno por microservicio REST).

---

## 2. Puertos, contenedores y nombres reales (`docker-compose.yml`)

Despliegue completo de **18 contenedores** en la red `unichat-red`:

| Servicio Compose | Contenedor(es) | `INSTANCE_ID` | Puerto interno | Puerto host | Rol |
|---|---|---|---|---|---|
| `web-cliente` | `web-cliente` | — | `80` | `8000` | SPA vanilla + proxy `/api/` y `/ws` hacia `haproxy:80` |
| `haproxy` | `haproxy` | — | `80`, `8404` | `8080`, `8404` (`/stats`) | Balanceador L7 externo (HTTP + WebSocket, sin sticky sessions) |
| `api-gateway-1` | `api-gateway-1` | `gateway-1` | `8080` | `8088` (debug) | Enrutamiento por prefijo, balanceo y circuit breaker pasivo |
| `api-gateway-2` | `api-gateway-2` | `gateway-2` | `8080` | `8089` (debug) | Segunda réplica del API Gateway |
| `ms-usuarios` | `ms-usuarios` | `replica-1` | `8081` | `8081` | Registro y consulta de usuarios |
| `ms-usuarios-2` | `ms-usuarios-2` | `replica-2` | `8081` | `8084` | Segunda réplica de `ms-usuarios` |
| `ms-salas` | `ms-salas` | `salas-1` | `8082` | `8082` | Salas, membresías y bandera `notificacion_activa` |
| `ms-historial` | `ms-historial` | `historial-1` | `8083` | `8083` | Consumidor de `q.historial` y consulta paginada |
| `chat-server-1` | `chat-server-1` | `chat-server-1` | `8090` | `8091` | Servidor WebSocket + Redis Pub/Sub + TTL + publicador AMQP |
| `chat-server-2` | `chat-server-2` | `chat-server-2` | `8090` | `8092` | Segunda instancia de chat |
| `chat-server-3` | `chat-server-3` | `chat-server-3` | `8090` | `8093` | Tercera instancia de chat |
| `worker-notificaciones` | `worker-notificaciones` | `worker-notificaciones-1` | `8080` | `8086` | Consumidor `q.notificaciones`, reintentos, DLQ, webhooks |
| `sistema-externo` | `sistema-externo` | `sistema-externo-1` | `8080` | `8085` | Receptor idempotente `/webhook`, `/webhook/telegram` (mock) y `/eventos` |
| `redis` | `redis` | — | `6379` | `6379` | Broker Pub/Sub + claves TTL + keyspace events `Ex` |
| `rabbitmq` | `rabbitmq` | — | `5672`, `15672` | `5672`, `15672` | Exchange `chat.events`, `chat.dlx` y colas durables |
| `postgres-usuarios` | `postgres-usuarios` | — | `5432` | `5433` | BD `usuarios` en `tmpfs` (128 MB) |
| `postgres-salas` | `postgres-salas` | — | `5432` | `5434` | BD `salas` en `tmpfs` (128 MB) |
| `postgres-historial` | `postgres-historial` | — | `5432` | `5435` | BD `historial` en `tmpfs` (256 MB) |

---

## 3. Convenciones generales y endpoints `/health`

- **Codificación y fechas:** JSON UTF-8 (`Content-Type: application/json; charset=utf-8`), timestamps UTC en formato RFC3339 / RFC3339Nano, UUID v4 para identificadores.
- **Cabeceras HTTP de trazabilidad:**
  - `X-Request-Id`: UUID propagado o generado por el `api-gateway`.
  - `X-Gateway`: `gateway-1` o `gateway-2`.
  - `X-Instance`: ID de la réplica/instancia que atendió la petición (`replica-1`, `replica-2`, `salas-1`, `historial-1`, `chat-server-1..3`, `worker-notificaciones-1`, `sistema-externo-1`).
- **Formato estándar de error HTTP (`shared/web.ErrorDTO`):**

```json
{
  "error": "conflicto",
  "mensaje": "el usuario 'ana' ya está registrado",
  "instancia": "replica-1",
  "timestamp": "2026-12-05T01:20:00.123456Z"
}
```

### Contratos reales de `GET /health` (`200 OK`, usando `"estado": "ok"`)

| Servicio | Endpoint(s) | Ejemplo de payload JSON |
|---|---|---|
| `api-gateway` | `GET /health` | `{"estado":"ok","instancia":"gateway-1","upstreams":{"usuarios":[...],"salas":"http://ms-salas:8082","historial":"http://ms-historial:8083","chat":[...]}}` |
| `ms-usuarios` | `GET /health` y `GET /api/usuarios/health` | `GET /health`: `{"estado":"ok","servicio":"ms-usuarios","instancia":"replica-1"}`<br>`GET /api/usuarios/health`: `{"estado":"ok","servicio":"ms-usuarios","replica":"replica-1","instancia":"replica-1"}` |
| `ms-salas` | `GET /health` y `GET /api/salas/health` | `{"estado":"ok","servicio":"ms-salas","instancia":"salas-1"}` |
| `ms-historial` | `GET /health` y `GET /api/historial/health` | `{"estado":"ok","servicio":"ms-historial","instancia":"historial-1","rabbitmq":"conectado"}` |
| `chat-server` | `GET /health` | `{"estado":"ok","instancia":"chat-server-1","redis":"conectado","rabbitmq":"conectado"}` |
| `worker-notificaciones` | `GET /health` | `{"estado":"ok","instancia":"worker-notificaciones-1","rabbitmq":"conectado","cola":"q.notificaciones","mensajesPendientes":0}` |
| `sistema-externo` | `GET /health` | `{"estado":"ok","instancia":"sistema-externo-1","eventosGuardados":0,"telegramMockEnviados":0}` |
| `web-cliente` | `GET /health` | `{"estado":"ok","servicio":"web-cliente"}` |

---

## 4. Contrato WebSocket nativo (`chat-server`, sin STOMP)

- **Endpoint de conexión:** `ws://localhost:8080/ws?usuario=<nombre>&sala=<UUID>` (también accesible vía `ws://localhost:8000/ws?...` a través de `web-cliente` nginx).
- **Protocolo:** WebSocket RFC 6455 nativo con tramas JSON (sin STOMP ni SockJS).
- **Handshake (`chat-server/handler.go`):**
  1. Valida que los query params `usuario` y `sala` no estén vacíos; si falta alguno, responde `400 Bad Request` (`error: "handshake_invalido"`).
  2. Si `sala` es un UUID válido, precarga `GET http://ms-salas:8082/api/salas/{sala}` (timeout 2 s, caché 30 s) para conocer `nombre` y `notificacion_activa`.
  3. Responde `101 Switching Protocols` con cabeceras `X-Gateway` y `X-Instance`.
  4. Registra al cliente en Redis (`presence:{usuario}` y `presence:salas:{usuario}` con `EX 30`), suscribe dinámicamente la instancia a `chat:sala:{salaId}`, `chat:presence:{salaId}` y `chat:typing:{salaId}` si es el primer cliente local en esa sala, y publica `usuario_en_linea`.

### Mensajes WebSocket Cliente → Servidor

| `tipo` | Payload JSON | Comportamiento en `chat-server` |
|---|---|---|
| `"mensaje"` *(o vacío)* | `{"tipo":"mensaje","contenido":"Hola equipo"}` | Rechaza contenido vacío. Resuelve `salaNombre` y `notificacion_activa` desde caché/`ms-salas` (ignora cualquier `notificacion_activa` del cliente). Genera `eventId` UUID v4 y publica en Redis `chat:sala:{salaId}` (sin eco local) y en RabbitMQ `chat.events`. |
| `"heartbeat"` | `{"tipo":"heartbeat"}` | Renueva `SET presence:{usuario} {json} EX 30` y `SET presence:salas:{usuario} {salaId} EX 30` sin hacer broadcast. |
| `"typing"` | `{"tipo":"typing"}` | Aplica throttle en memoria (máximo 1 escritura cada 1 s por `salaId:usuario`). Si pasa, ejecuta `SET typing:{salaId}:{usuario} 1 EX 3` y publica `usuario_escribiendo` en `chat:typing:{salaId}`. |

### Eventos WebSocket Servidor → Clientes

| Origen (canal Redis) | `tipo` | Payload JSON |
|---|---|---|
| `chat:sala:{salaId}` | `"mensaje"` | `{"eventId":"...","tipo":"mensaje","salaId":"...","salaNombre":"...","usuario":"ana","contenido":"Hola","notificacion_activa":true,"instancia":"chat-server-1","enviadoEn":"2026-12-05T01:20:00.123Z"}` |
| `chat:presence:{salaId}` | `"usuario_en_linea"` / `"usuario_fuera_linea"` | `{"tipo":"usuario_en_linea","usuario":"ana","salaId":"..."}` |
| `chat:typing:{salaId}` | `"usuario_escribiendo"` / `"usuario_dejo_escribir"` | `{"tipo":"usuario_escribiendo","usuario":"ana","salaId":"..."}` |

- **Desconexión:** Si el cierre es limpio (`CloseNormalClosure` / `CloseGoingAway`), `chat-server` verifica existencia, borra `presence:{usuario}` y `presence:salas:{usuario}` con `DEL` y publica `usuario_fuera_linea`. Si el cierre es abrupto (crash o corte TCP), deja vencer el TTL (≤30 s) para que `__keyevent@0__:expired` dispare `usuario_fuera_linea` desde la instancia dueña. Si era el último cliente local de la sala, ejecuta `UNSUBSCRIBE` de los 3 canales.

---

## 5. Contrato de Redis (broker externo)

- **Imagen y comando:** `redis:7-alpine` ejecutado con `redis-server --save "" --appendonly no --notify-keyspace-events Ex`.
- **Configuración:** exclusivamente mediante la variable de entorno `REDIS_URL=redis://redis:6379/0`.

### 5.1 Canales Pub/Sub y Keyspace

| Canal / Patrón | Operación | Descripción |
|---|---|---|
| `chat:sala:{id}` | `SUBSCRIBE` / `PUBLISH` / `UNSUBSCRIBE` | Difusión de mensajes `EventoChat` entre todas las instancias con clientes en la sala `{id}`. |
| `chat:presence:{id}` | `SUBSCRIBE` / `PUBLISH` / `UNSUBSCRIBE` | Eventos incrementales `usuario_en_linea` y `usuario_fuera_linea` por sala. |
| `chat:typing:{id}` | `SUBSCRIBE` / `PUBLISH` / `UNSUBSCRIBE` | Eventos `usuario_escribiendo` y `usuario_dejo_escribir` por sala. |
| `__keyevent@0__:expired` | `PSUBSCRIBE` | Notificaciones de expiración TTL para disparar `usuario_fuera_linea` (`presence:*`) y `usuario_dejo_escribir` (`typing:*`). |

### 5.2 Claves en Redis

| Clave | Valor | TTL | Uso |
|---|---|---|---|
| `presence:{usuario}` | JSON `{"instancia":"chat-server-1","actualizadoEn":"..."}` | `30 s` | Estado vivo del usuario; renovado por `heartbeat` cada 10 s. |
| `presence:salas:{usuario}` | `{salaId}` | `30 s` | Mapeo usuario → sala para filtrar `GET /api/presencia/{salaId}` usando `SCAN` (nunca `KEYS`). |
| `typing:{sala}:{usuario}` | `"1"` | `3 s` | Indicador de escritura; máximo 1 `SET` por segundo por usuario/sala. |
| `dedup:exp:{clave}` | `"1"` | `2 s` | Candado `SET NX` para que solo una instancia publique `usuario_dejo_escribir` al expirar `typing:*`. |
| `worker:dedup:{eventId}` | `"1"` | `24 h` (`86400 s`) | Deduplicación en `worker-notificaciones` escrita **después** de entregar con éxito ambos webhooks. |
| `externo:evento:{eventId}` | `"1"` | `24 h` (`86400 s`) | Idempotencia atómica `SET NX EX 86400` en `sistema-externo` (`POST /webhook`). |

---

## 6. Contrato de RabbitMQ y `worker-notificaciones`

- **Broker:** `rabbitmq:3-management`, configurado vía `RABBITMQ_URL` (`amqp://guest:guest@rabbitmq:5672/`). Sin volumen persistente en Compose (las colas y mensajes sobreviven a `restart`, no a `down`).
- **Topología declarada de forma idempotente por publicador y consumidores:**
  - Exchange principal: `chat.events` (`fanout`, `durable=true`, `autoDelete=false`).
  - Exchange DLX: `chat.dlx` (`direct`, `durable=true`, `autoDelete=false`).
  - Cola de muertos: `q.dlq` (`durable=true`), enlazada a `chat.dlx` con routing key `"dlq"`.
  - Colas consumidoras: `q.historial` y `q.notificaciones` (`durable=true`, `x-dead-letter-exchange="chat.dlx"`, `x-dead-letter-routing-key="dlq"`), enlazadas a `chat.events`.
- **Publicación (`chat-server`):** `Mandatory: false`, `Immediate: false`, `DeliveryMode: amqp.Persistent (2)`, `ContentType: application/json`, `MessageId: ev.EventID`.
- **Consumo en `ms-historial` (`q.historial`):** `Qos(10)`, ACK manual (`autoAck=false`). Si el JSON es inválido o faltan campos (`ErrEventoInvalido`), hace `Nack(false, false)` → `q.dlq`; ante error transitorio de BD, hace `Nack(false, true)`.
- **Consumo en `worker-notificaciones` (`q.notificaciones`):** `Qos(1)`, ACK manual (`autoAck=false`):
  1. Verifica `EXISTS worker:dedup:{eventId}` en Redis; si ya existe, hace `Ack(false)` sin reenviar webhooks.
  2. Envía `POST WEBHOOK_EXTERNO_URL` (`http://sistema-externo:8080/webhook`) con cabecera `X-Event-Id: <eventId>`.
  3. Si `evento.Notificar()` (`notificacion_activa == true`) es verdadero, envía mensaje a Telegram (`TELEGRAM_MOCK_URL` si `TELEGRAM_MOCK=true`, o `https://api.telegram.org/bot<TELEGRAM_BOT_TOKEN>/sendMessage` si `TELEGRAM_MOCK=false`) con formato `"<usuario>: <contenido>"`.
  4. **Reintentos:** ante error de red, timeout HTTP (5 s) o HTTP `5xx`/`429` (respetando `parameters.retry_after` en Telegram 429), reintenta hasta **5 veces** con backoff exponencial **`1 s → 2 s → 4 s → 8 s → 16 s`**.
  5. **Confirmación / NACK:**
     - Entrega exitosa (`2xx` o `4xx != 429/5xx`): escribe `SET worker:dedup:{eventId} 1 NX EX 86400` y envía `Ack(false)`.
     - Cancelación de contexto durante apagado (`ctx.Err() != nil`): **no** marca `worker:dedup` y envía `Nack(false, true)` (`requeue=true`).
     - JSON inválido, `eventId` vacío o 5 reintentos agotados: **no** marca `worker:dedup` y envía `Nack(false, false)` → `chat.dlx` → `q.dlq`.

---

## 7. DTO `EventoChat` y bandera `notificacion_activa`

Estructura exacta de `EventoChat` generada por `chat-server/hub.go` (`PublicarMensaje`):

```json
{
  "eventId": "5fb5c52a-11ba-483f-b835-70247bf22279",
  "tipo": "mensaje",
  "salaId": "49dbcd29-ca36-4404-9b7f-c2074807276b",
  "salaNombre": "Sala-A-202757",
  "usuario": "Alice",
  "contenido": "hola",
  "notificacion_activa": true,
  "instancia": "chat-server-2",
  "enviadoEn": "2026-12-05T01:27:58.525366Z"
}
```

- `tipo` es **`"mensaje"`** (no `"MENSAJE_CREADO"`).
- `notificacion_activa` y `salaNombre` los resuelve `chat-server` consultando `GET http://ms-salas:8082/api/salas/{salaId}` (timeout 2 s, caché en memoria por 30 s). Cualquier `notificacion_activa` enviado en el JSON del cliente WebSocket es **ignorado**. Si `ms-salas` no responde o la sala no existe, aplica fail-safe `notificacion_activa: false`.

---

## 8. Contrato de `sistema-externo` e idempotencia del webhook

Puerto interno `8080`, puerto host `8085`:

| Método y ruta | Request | Respuesta y almacenamiento |
|---|---|---|
| `POST /webhook` | Cuerpo JSON `EventoWebhook` (requiere `eventId` no vacío) + header `X-Event-Id`. | Ejecuta `SET externo:evento:{eventId} 1 NX EX 86400` en Redis.<br>- Si es nuevo: guarda en slice en RAM (`recibidoEn` UTC) y responde **`201 Created`**: `{"ok":true,"eventId":"..."}`.<br>- Si ya existía en Redis: descarta y responde **`200 OK`**: `{"duplicado":true,"eventId":"..."}`. |
| `POST /webhook/telegram` | `{"chat_id":"...","text":"..."}` | Simula el endpoint `sendMessage` de Telegram cuando `TELEGRAM_MOCK=true`. Responde `200 OK` con `{"ok":true,"result":{"message_id":N}}`. |
| `GET /eventos` | Query opcional `?page=0&size=100` (máx. `size=100`). | `200 OK` con `{"page":0,"size":100,"total":N,"eventos":[...],"telegramMockTotal":M,"telegramMock":[...]}`. |
| `GET /health` | — | `200 OK` con `{"estado":"ok","instancia":"sistema-externo-1","eventosGuardados":N,"telegramMockEnviados":M}`. |

---

## 9. Bases de datos (3 PostgreSQL independientes en `tmpfs`)

Cada microservicio REST posee su propia instancia PostgreSQL 16 (`tmpfs` en `/var/lib/postgresql/data`; los datos viven en RAM y se pierden al reiniciar el contenedor Postgres) y ejecuta su `esquema.sql` embebido vía `//go:embed` al iniciar:

| Contenedor | Base | Tablas e índices reales | Reglas clave |
|---|---|---|---|
| `postgres-usuarios` (`:5433`) | `usuarios` | `usuarios (id UUID PK, nombre TEXT, nombre_normalizado TEXT UNIQUE, creado_en TIMESTAMPTZ)` | Compartida entre `replica-1` y `replica-2`; `23505` → `409 Conflict`. |
| `postgres-salas` (`:5434`) | `salas` | `salas (id UUID PK, nombre TEXT, creada_por TEXT, notificacion_activa BOOLEAN, creada_en TIMESTAMPTZ)` + índice `idx_salas_nombre_norm` (`LOWER(TRIM(nombre))`) + `salas_miembros (sala_id, usuario PK)` | Creación con creador agregado como miembro; unión idempotente. |
| `postgres-historial` (`:5435`) | `historial` | `mensajes (id UUID PK, event_id UUID UNIQUE, sala_id UUID, usuario TEXT, contenido TEXT, instancia TEXT, enviado_en TIMESTAMPTZ)` + `idx_mensajes_sala_enviado (sala_id, enviado_en DESC)` | Inserción idempotente con `ON CONFLICT (event_id) DO NOTHING`. |

---

## 10. Rutas del API Gateway y balanceo (`haproxy` + `api-gateway`)

Todo el tráfico del cliente entra por **HAProxy** (`http://localhost:8080`, o proxeado desde `web-cliente` en `http://localhost:8000`) que balancea en `roundrobin` (sin sesiones pegajosas) hacia `api-gateway-1:8080` y `api-gateway-2:8080`, con `option httpchk GET /health` (`inter 1s fall 2 rise 2`), `retries 2`, `option redispatch` y `timeout tunnel 3600s`. Estadísticas en vivo: `http://localhost:8404/stats`.

### Tabla de enrutamiento de `api-gateway` (preserva path y query intactos)

| Prefijo | Destino | Estrategia de balanceo y resiliencia |
|---|---|---|
| `/api/usuarios/**` | `USUARIOS_UPSTREAMS` (`ms-usuarios:8081`, `ms-usuarios-2:8081`) | Round-robin atómico + circuit breaker pasivo (`FAIL_THRESHOLD=3`, cooldown `10s`, backoff lineal/doble en `half_open` `10s→20s→40s`, `Dialer.Timeout=1.5s`, 1 reintento en otro upstream sano). `2xx/3xx/4xx` resetean; `5xx`/error de red abren el breaker; si ambos están en cooldown responde `503 {"error":"sin_upstreams_disponibles"}`. |
| `/api/salas/**` | `SALAS_UPSTREAM` (`ms-salas:8082`) | Upstream único (si falta config o falla conexión, `502`). |
| `/api/historial/**` | `HISTORIAL_UPSTREAM` (`ms-historial:8083`) | Upstream único (si falta config o falla conexión, `502`). |
| `/api/presencia/**` | `CHAT_UPSTREAMS` (`chat-server-1..3:8090`) | Round-robin atómico con el mismo circuit breaker pasivo y 1 reintento acotado. El endpoint implementado es `GET /api/presencia/{salaId}`. |
| `/ws/**` | `CHAT_UPSTREAMS` (`chat-server-1..3:8090`) | Round-robin atómico puro (`SiguienteSimple`), **sin** circuit breaker ni reintentos sobre el upgrade HTTP `101`; túnel WebSocket bidireccional directo. |
| Cualquier otra ruta | — | `404 {"error":"ruta_no_encontrada"}`. |

### Endpoints REST completos expuestos por los microservicios

- **`ms-usuarios`:**
  - `POST /api/usuarios` (`{"nombre":"ana"}`) → `201 Created` (`UsuarioDTO`) o `409 Conflict`.
  - `GET /api/usuarios/{nombre}` → `200 OK` (`UsuarioDTO`) o `404`.
  - `GET /api/usuarios` → `200 OK` (`{"instancia":"...","usuarios":[...]}`).
  - `GET /api/usuarios/health` → `200 OK` (`{"estado":"ok","servicio":"ms-usuarios","replica":"...","instancia":"..."}`).
- **`ms-salas`:**
  - `POST /api/salas` (`{"nombre":"...","creadaPor":"...","notificacion_activa":true}`) → `201 Created` (`SalaDTO`).
  - `GET /api/salas` → `200 OK` (`[SalaDTO, ...]`).
  - `GET /api/salas/{id}` → `200 OK` (`SalaDTO`).
  - `POST /api/salas/{id}/unirse` (`{"usuario":"..."}`) → `200 OK` (`SalaDTO`).
  - `PATCH /api/salas/{id}/notificaciones` (`{"notificacion_activa":false}`) → `200 OK` (`SalaDTO`).
- **`ms-historial`:**
  - `GET /api/historial/{salaId}?page=0&size=50` (máx. `size=100`, últimos mensajes en orden cronológico ascendente) → `200 OK` (`{"salaId":"...","page":0,"size":50,"totalElementos":N,"totalPaginas":P,"mensajes":[...]}`).
- **`chat-server`:**
  - `GET /api/presencia/{salaId}` → `200 OK` (`{"salaId":"...","instancia":"...","enEstaInstancia":[...],"usuariosEnLinea":[...]}`).

---

## 11. Diagrama de topología

```text
                    Navegador / Cliente (HTTP + WebSocket)
                                     │
                                     ▼
                     [ web-cliente (nginx :8000->80) ]
                      sirve SPA + proxea /api/ y /ws
                                     │
                                     ▼
               [ haproxy (:8080->80) | Stats :8404/stats ]
                  balance roundrobin · retries 2 · redispatch
                       ┌─────────────┴─────────────┐
                       ▼                           ▼
           [ api-gateway-1 (:8088) ]   [ api-gateway-2 (:8089) ]
            circuit breaker REST · round-robin WS
           ┌───────────┬──────────┬──────────┴────────────┐
           ▼           ▼          ▼                       ▼
     ms-usuarios×2  ms-salas  ms-historial       chat-server-1..3 (:8091..93)
     (:8081/:8084)  (:8082)    (:8083)            WS + caché ms-salas 30s
           │           │          ▲               │                │
           ▼           ▼          │ q.historial   │ pub/sub + TTL  │ publish
     postgres-     postgres-  postgres-           ▼                ▼
     usuarios      salas      historial      [ redis (:6379) ] [ rabbitmq (:5672/:15672) ]
     (tmpfs)       (tmpfs)    (tmpfs)        chat:sala/presence  chat.events (fanout)
                                             /typing + Ex          ├─► q.historial ──► ms-historial
                                                                   └─► q.notificaciones ──► worker-notificaciones (:8086)
                                                                                             ├─► Telegram Bot API / Mock
                                                                                             ├─► sistema-externo (:8085 /webhook)
                                                                                             └─► chat.dlx ──► q.dlq
```
