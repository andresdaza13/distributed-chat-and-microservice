# SPEECH_DEFENSA.md — Guía rápida de sustentación (UniChat)

Guion técnico alineado con los **12 criterios de la rúbrica oficial**, respuestas preparadas ante **preguntas adversariales** y **tiempos reales** de ejecución en vivo.

---

## 1. Los 12 criterios de la rúbrica (speech + evidencia exacta)

### 1. Chat con múltiples instancias y Redis pub/sub (15 %)
- **Speech:** *«Desplegamos 3 instancias independientes de `chat-server` detrás de HAProxy y dos API Gateways. Cuando Alice envía un mensaje en `chat-server-2`, la instancia publica en el canal Redis `chat:sala:{id}` sin hacer eco local, y las instancias suscritas entregan el mismo `eventId` a los clientes de esa sala en milisegundos, manteniendo aislamiento entre salas.»*
- **Evidencia en vivo:** Ejecutar `cd unichat; go run ./tests/ws_loadtest.go` o abrir 2 pestañas en `http://localhost:8000` (el pie de cada mensaje muestra `vía chat-server-X`) + `docker compose logs --tail=25 chat-server-1 chat-server-2 chat-server-3` mostrando `publish` y `deliver`.

### 2. Redis como broker externo (5 %)
- **Speech:** *«Redis corre como contenedor independiente `redis:7-alpine` configurado con `--save "" --appendonly no` para operar estrictamente como broker efímero y almacén TTL en memoria, conectado únicamente mediante la variable de entorno `REDIS_URL`. Usamos canales explícitos `chat:sala:{id}`, `chat:presence:{id}` y `chat:typing:{id}` con suscripción y desuscripción dinámica por sala.»*
- **Evidencia en vivo:** Mostrar sección `redis` de `docker-compose.yml` y ejecutar con clientes conectados `docker exec redis redis-cli PUBSUB CHANNELS` para ver los canales activos.

### 3. Clave TTL de presencia (10 %)
- **Speech:** *«Al conectarse un usuario, `chat-server` escribe `presence:{usuario}` y `presence:salas:{usuario}` en Redis con TTL de 30 segundos y el cliente los renueva cada 10 s mediante tramas `{"tipo":"heartbeat"}`. Si el cliente cierra la pestaña abruptamente, el TTL expira en ≤30 s y Redis dispara una keyspace notification `__keyevent@0__:expired` que actualiza la lista de conectados en tiempo real y en `GET /api/presencia/{salaId}` filtrado por sala.»*
- **Evidencia en vivo:** Ejecutar `cd unichat; go run ./tests/ws_loadtest.go -presencia` (o cerrar una pestaña en `http://localhost:8000` y observar la columna derecha + `docker exec redis redis-cli TTL presence:<usuario>`).

### 4. Clave TTL de «escribiendo» (5 %)
- **Speech:** *«Cada pulsación en el chat se limita con throttling a máximo 1 escritura por segundo en memoria por conexión antes de ejecutar `SET typing:{sala}:{usuario} 1 EX 3` en Redis y publicar `usuario_escribiendo`. Al dejar de teclear, la clave expira sola en 3 s y un candado `SETNX` evita duplicar el evento `usuario_dejo_escribir` entre las 3 instancias.»*
- **Evidencia en vivo:** En la salida de `ws_loadtest.go -presencia` mostrar el bloque `[TYPING THROTTLE OK]` (5 eventos → 1 `SET` + 4 `THROTTLED`) y `[TYPING EXPIRADO OK]` a los ~3 s, o escribir en una pestaña de `http://localhost:8000` viendo el texto en la otra pestaña.

### 5. RabbitMQ y worker (10 %)
- **Speech:** *«`chat-server` publica cada mensaje aceptado en el exchange fanout durable `chat.events`, que replica hacia las colas durables `q.historial` y `q.notificaciones` con `ACK` manual y `prefetch=1` en el worker. Si `worker-notificaciones` se detiene, los mensajes se acumulan en `q.notificaciones` sin perderse y al arrancar de nuevo los procesa en orden.»*
- **Evidencia en vivo:** Abrir RabbitMQ Management (`http://localhost:15672`, `guest/guest`), ejecutar `docker compose stop worker-notificaciones`, enviar 3 mensajes (`ws_loadtest.go -enviar 3` o desde `http://localhost:8000`), mostrar `Ready = 3` en `q.notificaciones`, correr `docker compose start worker-notificaciones` y verificar descarga `3 → 0` y llegada en `http://localhost:8085/eventos`.

### 6. Webhooks a Telegram y al sistema externo (10 %)
- **Speech:** *«El worker entrega cada evento vía HTTP POST al sistema externo y al Bot API de Telegram consultando la bandera real `notificacion_activa` que `chat-server` obtiene desde `ms-salas` (con caché de 30 s e ignorando manipulaciones del cliente). Si un webhook falla, aplica backoff exponencial de 5 reintentos (`1, 2, 4, 8, 16 s`) antes de hacer `Nack(requeue=false)` hacia `chat.dlx → q.dlq`, mientras el receptor idempotente descarta duplicados por `eventId` vía `SETNX externo:evento:{eventId}`.»*
- **Evidencia en vivo:** Mostrar `docker compose stop sistema-externo`, enviar 1 mensaje con `ws_loadtest.go -enviar 1`, seguir `docker compose logs -f worker-notificaciones` hasta ver `reintento_1..5 → dlq` (~61 s) y ver `q.dlq = 1` en `:15672`; luego iniciar `sistema-externo` y mostrar `GET http://localhost:8085/eventos` y la entrega en el grupo de Telegram (con `.env` configurado) + prueba de idempotencia `200 {"duplicado":true}`.

### 7. API Gateway y microservicios (10 %)
- **Speech:** *«Tenemos 3 microservicios REST desacoplados (`ms-usuarios`, `ms-salas`, `ms-historial`), cada uno con su propio contenedor PostgreSQL 16 en RAM (`tmpfs`), sin compartir base entre servicios. Todo el tráfico entra unificado a través de `api-gateway`, que enruta por prefijo preservando paths y trazando `X-Gateway`, `X-Instance` y `X-Request-Id`.»*
- **Evidencia en vivo:** Mostrar `docker compose ps` (los 3 `postgres-*` separados) y lanzar peticiones vía `http://localhost:8080` a `/api/usuarios`, `/api/salas`, `/api/historial/{id}`, `/api/presencia/{id}` y `/ws`.

### 8. Balanceo antes del gateway en HAProxy stats (7 %)
- **Speech:** *«HAProxy es la entrada única en `:8080` y balancea en round-robin puro entre `api-gateway-1` y `api-gateway-2` sin sesiones pegajosas, usando health checks HTTP activos (`GET /health`), `retries 2` y `option redispatch` para absorber fallos en vuelo durante la ventana de detección.»*
- **Evidencia en vivo:** Abrir `http://localhost:8404/stats`, lanzar un bucle de `curl` a `http://localhost:8080/api/usuarios/health` viendo repartirse las sesiones entre `gateway-1` y `gateway-2`, ejecutar `docker compose stop api-gateway-1`, refrescar `/stats` hasta ver `gateway-1` en rojo `DOWN`, y comprobar que las peticiones siguen respondiendo `200 OK` vía `gateway-2` (y `ws_loadtest.go -caida-gw` demuestra la reconexión WS).

### 9. Balanceo dentro del API Gateway (8 %)
- **Speech:** *«Dentro de cada API Gateway implementamos round-robin atómico entre `ms-usuarios` (`replica-1`) y `ms-usuarios-2` (`replica-2`), que comparten `postgres-usuarios` para mantener consistencia en el índice `UNIQUE` case-insensitive. Al caer una réplica, el retry acotado con `Dialer.Timeout` de `1.5s` y el circuit breaker pasivo (`FAIL_THRESHOLD=3`, cooldown `10s`) excluyen la réplica caída y mantienen el servicio respondiendo 100 % `200 OK`.»*
- **Evidencia en vivo:** Ejecutar 4 veces `curl.exe -s http://localhost:8080/api/usuarios/health` mostrando `replica-1` y `replica-2` en el JSON; luego `docker compose stop ms-usuarios-2` y lanzar 6 `curl` seguidos obteniendo 6/6 en `200 OK`; finalmente `docker compose start ms-usuarios-2`, esperar `(healthy)` + 11 s y mostrar la recuperación `half_open → closed` en `docker compose logs api-gateway-1 api-gateway-2`.

### 10. Despliegue (5 %)
- **Speech:** *«Todo el sistema está definido declarativamente en un único `docker-compose.yml` con healthchecks ordenados, `depends_on` con condición `service_healthy` y bloque `build:` en todas las réplicas para levantar los 18 contenedores desde cero con un solo `docker compose up -d`.»*
- **Evidencia en vivo:** Mostrar `docker compose ps` (todos `healthy`) y `docker compose config` si preguntan por la resolución de builds en réplicas.

### 11. Funcionalidades del usuario en vivo (10 %)
- **Speech:** *«A través de nuestro cliente web en `http://localhost:8000` ejecutamos de punta a punta todas las historias de usuario: registro con detección de duplicado `409`, creación y unión a salas, carga automática de los últimos 50 mensajes del historial al entrar, chat en tiempo real entre instancias distintas, presencia TTL por sala, indicador de escribiendo y reconexión automática transparente si cae una instancia.»*
- **Evidencia en vivo:** Abrir dos pestañas en `http://localhost:8000` (ej. Ana y Bob), registrar un usuario nuevo (`201`) y repetir el nombre (`409`), crear una sala, unirse desde la otra pestaña, chatear, recargar para ver historial de `ms-historial`, y usar «Reconectar WS (HU-09)» o detener un `chat-server`.

### 12. Sustentación individual (5 %)
- **Speech:** *«Cada servicio tiene responsabilidades acotadas, contratos verificados en `CONTRATOS.md` y pruebas unitarias por paquete (`go test -v ./...`) que respaldan los mecanismos distribuidos críticos: circuit breaker, TTL/throttling en Redis, idempotencia y backoff exponencial.»*
- **Evidencia en vivo:** Mostrar el diagrama en `CONTRATOS.md` y ejecutar `cd unichat; go test -v ./...` si solicitan evidencia de pruebas automatizadas.

---

## 2. Preguntas adversariales y respuesta preparada (5 trampas)

### 1. *«¿Qué pasa si matas el worker en vuelo durante un reintento?»*
- **Respuesta preparada:** *«Implementamos un patrón combinado de **dedup post-entrega** en el worker e **idempotent receiver** en el sistema externo. El worker solo escribe `worker:dedup:{eventId}` en Redis después de entregar con éxito todos los webhooks requeridos; si muere por `kill` o apagado (`SIGTERM`) en mitad de un reintento, RabbitMQ redespacha el mensaje no confirmado (`Nack(false, true)` en cancelación de contexto) para completar los envíos pendientes, y `sistema-externo` descarta cualquier reenvío parcial usando su llave atómica `SETNX externo:evento:{eventId} EX 86400` sin duplicar registros.»*

### 2. *«¿Qué pasa si reinicias Redis durante la sustentación?»*
- **Respuesta preparada:** *«Como Redis corre intencionalmente sin persistencia (`--save "" --appendonly no`) en su rol de broker efímero, los 3 `chat-server` detectan el corte y reconectan re-suscribiendo automáticamente sus salas y `__keyevent@0__:expired` en ~2 segundos. Las claves `presence:*` desaparecidas se reconstruyen solas en ≤10 s con el siguiente heartbeat de los clientes activos, y en una ventana sin reinicio la deduplicación por `SETNX` tanto en el worker como en el sistema externo protege contra duplicados de entrega.»*

### 3. *«¿Por qué 17 o 18 contenedores y no 15?»*
- **Respuesta preparada:** *«La guía en la página 4 indica "15 contenedores propios más las bases de datos" listando explícitamente al registro de servicios (Consul/Eureka) como opcional cuando el gateway usa upstreams fijos. Como nuestro API Gateway enruta por variables de entorno y HAProxy usa DNS interno de Docker, omitimos Consul (quedan 14 contenedores backend/brokers propios), sumamos el contenedor `web-cliente` para servir la SPA en `:8000` y los 3 contenedores PostgreSQL independientes en `tmpfs`, dando 18 contenedores en total.»*

### 4. *«¿Por qué no hay UI Angular?»*
- **Respuesta preparada:** *«La tabla de Datos Generales en la página 1 de la guía establece explícitamente tecnologías libres (con la única obligatoriedad de Redis, RabbitMQ, Docker Compose y Bot API de Telegram), mientras que las 9 historias de usuario evalúan comportamiento observable en vivo. Implementamos una SPA ligera en HTML+JS vanilla detrás de Nginx sin dependencias ni pasos de build pesados que cumple exactamente todas las historias de usuario y expone además las cabeceras de trazabilidad `X-Gateway` y `X-Instance` en pantalla.»*

### 5. *«Detén un gateway en medio de un bucle de `curl`: ¿cero errores 502?»*
- **Respuesta preparada:** *«Sí. En `haproxy.cfg`, aunque el health check activo `GET /health` tarda hasta ~2 s en marcar el nodo caído (`inter 1s fall 2`), configuramos `retries 2` y `option redispatch` dentro de `backend gateways`: si una petición entrante toca a `api-gateway-1` justo cuando muere la conexión, HAProxy reintenta automáticamente y reasigna la petición hacia `api-gateway-2` de forma transparente para el cliente.»*

---

## 3. Tiempos esperados por comando (para la demo en vivo)

| Escenario / Comando | Tiempo real esperado | Detalle técnico para explicar mientras esperas |
|---|---|---|
| **Paso a `q.dlq` (5 reintentos)** con `sistema-externo` detenido | **~61 s por mensaje** *(esperar 65 s)* | Son **6 intentos HTTP** (1 inicial + 5 reintentos) con timeout HTTP de `5 s` (`6 × 5 s = 30 s`) más las esperas de backoff `1+2+4+8+16 = 31 s`. Enviar **1 solo mensaje** porque `prefetch=1` procesa en serie. |
| **Failover al detener `ms-usuarios-2`** (apertura de circuit breaker) | **~1.5 s por petición fallida** | Con `Dialer.Timeout = 1.5s`, cada petición que intenta el nodo caído antes de abrirse el breaker reintenta inmediatamente en `ms-usuarios` y responde `200 OK` en ~1.5 s. Tras 3 fallos por gateway (6 en total), pasa a ~5 ms. |
| **Recuperación del circuit breaker** (`half_open → closed`) | **Cooldown de 10 s** (+ arranque contenedor) | Esperar a que `docker compose ps ms-usuarios-2` muestre **`(healthy)`** y hayan pasado **≥11 s** desde el último fallo antes de probar; si se sondea antes de que levante, el cooldown se duplica a `20 s`. |
| **Expiración de `presence` al cerrar socket** | **20 s – 30 s** desde cierre *(~30 s desde último heartbeat)* | El TTL de `30 s` corre desde el último `SET` (`connect` o `heartbeat` cada 10 s), más `0.1–0.3 s` de jitter del ciclo activo `hz 10` de Redis. Cumple «en 30 s o menos» (HU-04). |
| **Expiración de `typing`** al dejar de teclear | **~3.0 s** desde el último `SET` | Al frenar el throttle (máx. 1 `SET/s`), la última escritura vence a los 3 s desde ese `SET` y dispara `usuario_dejo_escribir`. |
| **Detección de gateway caído en HAProxy stats** | **~2 s** para `DOWN` (`inter 1s fall 2`) | Gracias a `init-addr last,libc,none` y `hold ... 3600s`, la fila aparece en rojo como **`DOWN`** (no `MAINT (resolution)`), y vuelve a `UP` a los ~2 s de iniciar el contenedor (`rise 2`). |
