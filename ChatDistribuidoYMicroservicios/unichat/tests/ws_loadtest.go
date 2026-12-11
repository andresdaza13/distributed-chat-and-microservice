package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

type eventoWS struct {
	Tipo       string    `json:"tipo"`
	EventID    string    `json:"eventId"`
	SalaID     string    `json:"salaId"`
	Usuario    string    `json:"usuario"`
	Contenido  string    `json:"contenido"`
	Instancia  string    `json:"instancia"`
	EnviadoEn  string    `json:"enviadoEn"`
	recibidoEn time.Time `json:"-"`
}

type salaResp struct {
	ID                 string `json:"id"`
	Nombre             string `json:"nombre"`
	NotificacionActiva bool   `json:"notificacion_activa"`
}

type historialResp struct {
	SalaID         string `json:"salaId"`
	Page           int    `json:"page"`
	Size           int    `json:"size"`
	TotalElementos int64  `json:"totalElementos"`
	TotalPaginas   int    `json:"totalPaginas"`
	Mensajes       []struct {
		ID        string `json:"id"`
		SalaID    string `json:"salaId"`
		Usuario   string `json:"usuario"`
		Contenido string `json:"contenido"`
		Instancia string `json:"instancia"`
		EnviadoEn string `json:"enviadoEn"`
	} `json:"mensajes"`
}

type clientePrueba struct {
	nombre    string
	sala      string
	instancia string
	gateway   string
	status    string
	conn      *websocket.Conn
	mensajes  chan eventoWS
	cerrado   chan error
}

func crearSala(httpBase, nombre, creadaPor string) (salaResp, error) {
	cuerpo, _ := json.Marshal(map[string]any{
		"nombre":              nombre,
		"creadaPor":           creadaPor,
		"notificacion_activa": true,
	})
	resp, err := http.Post(httpBase+"/api/salas", "application/json", bytes.NewReader(cuerpo))
	if err != nil {
		return salaResp{}, err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusCreated {
		return salaResp{}, fmt.Errorf("POST /api/salas devolvió %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	var s salaResp
	if err := json.Unmarshal(data, &s); err != nil {
		return salaResp{}, err
	}
	return s, nil
}

func consultarHistorial(httpBase, salaID string) (historialResp, string, error) {
	url := fmt.Sprintf("%s/api/historial/%s?page=0&size=50", httpBase, salaID)
	resp, err := http.Get(url)
	if err != nil {
		return historialResp{}, "", err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return historialResp{}, string(data), fmt.Errorf("GET %s devolvió %d", url, resp.StatusCode)
	}
	var h historialResp
	if err := json.Unmarshal(data, &h); err != nil {
		return historialResp{}, string(data), err
	}
	return h, strings.TrimSpace(string(data)), nil
}

func conectar(wsBase, usuario, sala string) (*clientePrueba, error) {
	url := fmt.Sprintf("%s/ws?usuario=%s&sala=%s", wsBase, usuario, sala)
	conn, resp, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		status := ""
		if resp != nil {
			status = resp.Status
		}
		return nil, fmt.Errorf("dial %s (%s): %w", url, status, err)
	}
	inst := resp.Header.Get("X-Instance")
	if inst == "" {
		inst = "desconocida"
	}
	gw := resp.Header.Get("X-Gateway")
	if gw == "" {
		gw = "directo"
	}

	cp := &clientePrueba{
		nombre:    usuario,
		sala:      sala,
		instancia: inst,
		gateway:   gw,
		status:    resp.Status,
		conn:      conn,
		mensajes:  make(chan eventoWS, 64),
		cerrado:   make(chan error, 1),
	}

	go func() {
		for {
			_, data, rerr := conn.ReadMessage()
			if rerr != nil {
				cp.cerrado <- rerr
				return
			}
			var ev eventoWS
			if uerr := json.Unmarshal(data, &ev); uerr == nil {
				ev.recibidoEn = time.Now()
				cp.mensajes <- ev
			}
		}
	}()

	return cp, nil
}

func main() {
	gatewayHTTP := flag.String("http", "http://localhost:8080", "URL HTTP del API Gateway")
	gatewayWS := flag.String("gateway", "ws://localhost:8080", "URL WebSocket del API Gateway")
	directo := flag.Bool("direct", false, "Conectar directamente a chat-server-1 (8091), chat-server-2 (8092) y chat-server-3 (8093)")
	probarCaida := flag.Bool("caida", false, "Probar caída y reinicio de chat-server-3 manteniendo activos chat-server-1 y chat-server-2")
	probarCaidaGW := flag.Bool("caida-gw", false, "Probar caída y reinicio de api-gateway-1 detrás de HAProxy con WebSockets abiertos >10s")
	probarPresencia := flag.Bool("presencia", false, "Probar presencia TTL (30s + heartbeat), typing TTL (3s + throttling) y expiración vía keyspace")
	enviarCant := flag.Int("enviar", 0, "Enviar N mensajes con notificacion_activa=true a la sala indicada (-sala)")
	salaFlag := flag.String("sala", "", "ID de sala para -enviar")
	usuarioFlag := flag.String("usuario", "Alice", "Usuario emisor para -enviar")
	prefijoFlag := flag.String("prefijo", "msg", "Prefijo de contenido para -enviar")
	flag.Parse()

	if *probarCaida {
		ejecutarPruebaCaida(*gatewayHTTP)
		return
	}
	if *probarCaidaGW {
		ejecutarPruebaCaidaGateway(*gatewayHTTP, *gatewayWS)
		return
	}
	if *probarPresencia {
		ejecutarPruebaPresencia(*gatewayHTTP, *gatewayWS)
		return
	}
	if *enviarCant > 0 {
		ejecutarEnvioSimple(*gatewayWS, *salaFlag, *usuarioFlag, *prefijoFlag, *enviarCant)
		return
	}

	sufijo := time.Now().Format("150405")
	salaA, err := crearSala(*gatewayHTTP, "Sala-A-"+sufijo, "Alice")
	if err != nil {
		log.Fatalf("error creando sala A: %v", err)
	}
	salaB, err := crearSala(*gatewayHTTP, "Sala-B-"+sufijo, "Carol")
	if err != nil {
		log.Fatalf("error creando sala B: %v", err)
	}
	fmt.Printf("[SALAS CREADAS] salaA=%s (%s) | salaB=%s (%s)\n", salaA.ID, salaA.Nombre, salaB.ID, salaB.Nombre)

	urlAlice := *gatewayWS
	urlCarol := *gatewayWS
	urlBob := *gatewayWS
	if *directo {
		urlAlice = "ws://localhost:8091"
		urlCarol = "ws://localhost:8092"
		urlBob = "ws://localhost:8093"
	}

	alice, err := conectar(urlAlice, "Alice", salaA.ID)
	if err != nil {
		log.Fatalf("Alice fallo: %v", err)
	}
	defer alice.conn.Close()
	fmt.Printf("[HANDSHAKE] cliente Alice (sala=%s) -> %s | X-Instance=%s\n", alice.sala, alice.status, alice.instancia)

	carol, err := conectar(urlCarol, "Carol", salaB.ID)
	if err != nil {
		log.Fatalf("Carol fallo: %v", err)
	}
	defer carol.conn.Close()
	fmt.Printf("[HANDSHAKE] cliente Carol (sala=%s) -> %s | X-Instance=%s\n", carol.sala, carol.status, carol.instancia)

	bob, err := conectar(urlBob, "Bob", salaA.ID)
	if err != nil {
		log.Fatalf("Bob fallo: %v", err)
	}
	defer bob.conn.Close()
	fmt.Printf("[HANDSHAKE] cliente Bob (sala=%s) -> %s | X-Instance=%s\n", bob.sala, bob.status, bob.instancia)

	time.Sleep(250 * time.Millisecond)

	// 1. Alice envía "hola" en salaA (UUID real)
	t0 := time.Now()
	if err := alice.conn.WriteJSON(map[string]any{"contenido": "hola"}); err != nil {
		log.Fatalf("error enviando desde Alice: %v", err)
	}

	esperarMensaje := func(c *clientePrueba, etiqueta string) eventoWS {
		deadline := time.After(3 * time.Second)
		for {
			select {
			case ev := <-c.mensajes:
				if ev.Contenido != "" {
					return ev
				}
			case <-deadline:
				log.Fatalf("timeout esperando mensaje en %s", etiqueta)
			}
		}
	}

	evBob := esperarMensaje(bob, "Bob")
	fmt.Printf("cliente Alice (instancia=%s) envió; cliente Bob (instancia=%s, sala=%s) recibió en %d ms (eventId=%s, contenido=%q)\n",
		evBob.Instancia, bob.instancia, bob.sala, time.Since(t0).Milliseconds(), evBob.EventID, evBob.Contenido)

	evAlice := esperarMensaje(alice, "Alice")
	fmt.Printf("cliente Alice (instancia=%s) envió; cliente Alice (instancia=%s, sala=%s) recibió vía Redis en %d ms (eventId=%s)\n",
		evAlice.Instancia, alice.instancia, alice.sala, time.Since(t0).Milliseconds(), evAlice.EventID)

	// Verificar aislamiento en salaB
	select {
	case ev := <-carol.mensajes:
		if ev.Contenido != "" {
			log.Fatalf("FALLO DE AISLAMIENTO: Carol recibió mensaje de salaA: %+v", ev)
		}
	case <-time.After(600 * time.Millisecond):
		fmt.Printf("[AISLAMIENTO OK] cliente Carol (instancia=%s, sala=%s) NO recibió el mensaje de salaA\n", carol.instancia, carol.sala)
	}

	// 2. Carol envía en salaB (UUID real)
	t1 := time.Now()
	if err := carol.conn.WriteJSON(map[string]any{"contenido": "mensaje privado en sala-B"}); err != nil {
		log.Fatalf("error enviando desde Carol: %v", err)
	}
	evCarol := esperarMensaje(carol, "Carol")
	fmt.Printf("cliente Carol (instancia=%s) envió; cliente Carol (instancia=%s, sala=%s) recibió en %d ms (eventId=%s)\n",
		evCarol.Instancia, carol.instancia, carol.sala, time.Since(t1).Milliseconds(), evCarol.EventID)

	// 3. Esperar breve persistencia asíncrona vía RabbitMQ -> ms-historial y verificar GET /api/historial/{salaA}
	time.Sleep(500 * time.Millisecond)
	histA, rawA, err := consultarHistorial(*gatewayHTTP, salaA.ID)
	if err != nil {
		log.Fatalf("error consultando historial de salaA: %v", err)
	}
	fmt.Printf("[HISTORIAL SALA A] GET /api/historial/%s?page=0&size=50 -> totalElementos=%d\n%s\n",
		salaA.ID, histA.TotalElementos, rawA)
	if histA.TotalElementos < 1 {
		log.Fatalf("se esperaba al menos 1 mensaje persistido en historial de salaA")
	}

	os.Exit(0)
}

func ejecutarPruebaCaida(httpBase string) {
	sala, err := crearSala(httpBase, "Sala-Caida-"+time.Now().Format("150405"), "Alice")
	if err != nil {
		log.Fatalf("error creando sala para prueba de caída: %v", err)
	}

	alice, err := conectar("ws://localhost:8091", "Alice", sala.ID)
	if err != nil {
		log.Fatalf("Alice (chat-server-1) fallo: %v", err)
	}
	defer alice.conn.Close()

	dave, err := conectar("ws://localhost:8092", "Dave", sala.ID)
	if err != nil {
		log.Fatalf("Dave (chat-server-2) fallo: %v", err)
	}
	defer dave.conn.Close()

	bob, err := conectar("ws://localhost:8093", "Bob", sala.ID)
	if err != nil {
		log.Fatalf("Bob (chat-server-3) fallo: %v", err)
	}
	fmt.Printf("[PRE-CAIDA] Alice=%s, Dave=%s, Bob=%s conectados a sala=%s\n", alice.instancia, dave.instancia, bob.instancia, sala.ID)
	time.Sleep(200 * time.Millisecond)

	fmt.Println("[CAIDA] Ejecutando: docker compose stop chat-server-3")
	if out, err := exec.Command("docker", "compose", "stop", "chat-server-3").CombinedOutput(); err != nil {
		log.Fatalf("stop chat-server-3 fallo: %v (%s)", err, string(out))
	}

	select {
	case cerr := <-bob.cerrado:
		fmt.Printf("[ESPERADO] Bob (chat-server-3) vio cierre de conexión: %v\n", cerr)
	case <-time.After(5 * time.Second):
		log.Fatalf("Bob no detectó el cierre tras detener chat-server-3")
	}

	t0 := time.Now()
	if err := alice.conn.WriteJSON(map[string]any{"contenido": "seguimos vivos sin chat-server-3"}); err != nil {
		log.Fatalf("Alice no pudo enviar tras caída de chat-server-3: %v", err)
	}
	select {
	case ev := <-dave.mensajes:
		fmt.Printf("[RESILIENCIA OK] cliente Alice (instancia=%s) envió; cliente Dave (instancia=%s, sala=%s) recibió en %d ms tras caer chat-server-3 (contenido=%q)\n",
			ev.Instancia, dave.instancia, dave.sala, time.Since(t0).Milliseconds(), ev.Contenido)
	case <-time.After(3 * time.Second):
		log.Fatalf("Dave (chat-server-2) no recibió mensaje tras caída de chat-server-3")
	}

	fmt.Println("[RECUPERACION] Ejecutando: docker compose start chat-server-3")
	if out, err := exec.Command("docker", "compose", "start", "chat-server-3").CombinedOutput(); err != nil {
		log.Fatalf("start chat-server-3 fallo: %v (%s)", err, string(out))
	}
	time.Sleep(3 * time.Second)

	bob2, err := conectar("ws://localhost:8093", "Bob", sala.ID)
	if err != nil {
		log.Fatalf("Bob reconexión fallo: %v", err)
	}
	defer bob2.conn.Close()
	time.Sleep(200 * time.Millisecond)

	t1 := time.Now()
	if err := alice.conn.WriteJSON(map[string]any{"contenido": "bienvenido de vuelta Bob"}); err != nil {
		log.Fatalf("Alice fallo al enviar post-recuperación: %v", err)
	}
	select {
	case ev := <-bob2.mensajes:
		fmt.Printf("[RECONEXION OK] cliente Alice (instancia=%s) envió; cliente Bob (instancia=%s, sala=%s) recibió en %d ms tras reinicio (contenido=%q)\n",
			ev.Instancia, bob2.instancia, bob2.sala, time.Since(t1).Milliseconds(), ev.Contenido)
	case <-time.After(3 * time.Second):
		log.Fatalf("Bob no recibió mensaje tras reconectar a chat-server-3")
	}
}

func ejecutarPruebaPresencia(httpBase, wsBase string) {
	sala, err := crearSala(httpBase, "Sala-Presencia-"+time.Now().Format("150405"), "Alice")
	if err != nil {
		log.Fatalf("error creando sala de presencia: %v", err)
	}
	fmt.Printf("[SALA PRESENCIA] id=%s (%s)\n", sala.ID, sala.Nombre)

	// Conectar a Bob en chat-server-3 (directo) o vía gateway primero, para que escuche la llegada de Alice en chat-server-1.
	bob, err := conectar("ws://localhost:8093", "Bob", sala.ID)
	if err != nil {
		log.Fatalf("Bob (chat-server-3) fallo: %v", err)
	}
	defer func() {
		_ = bob.conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "fin"))
		_ = bob.conn.Close()
	}()
	fmt.Printf("[CONECTADO] Bob en instancia=%s (sala=%s)\n", bob.instancia, sala.ID)
	time.Sleep(250 * time.Millisecond)

	// Conectar a Alice vía API Gateway hasta aterrizar en chat-server-1 (con 2 gateways se requieren hasta 8 intentos).
	var alice *clientePrueba
	for intento := 0; intento < 8; intento++ {
		cand, cerr := conectar(wsBase, "Alice", sala.ID)
		if cerr != nil {
			log.Fatalf("Alice fallo: %v", cerr)
		}
		if cand.instancia == "chat-server-1" {
			alice = cand
			break
		}
		_ = cand.conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "rebalance"))
		_ = cand.conn.Close()
		time.Sleep(150 * time.Millisecond)
	}
	if alice == nil {
		log.Fatalf("no se pudo conectar a Alice en chat-server-1 vía gateway")
	}
	fmt.Printf("[CONECTADO] Alice vía gateway en instancia=%s (sala=%s)\n", alice.instancia, sala.ID)

	// 1. Verificar que Bob recibe usuario_en_linea de Alice
	esperarEvento := func(c *clientePrueba, tipo, usuario string, timeout time.Duration) (eventoWS, error) {
		deadline := time.After(timeout)
		for {
			select {
			case ev := <-c.mensajes:
				if ev.Tipo == tipo && (usuario == "" || ev.Usuario == usuario) {
					return ev, nil
				}
			case <-deadline:
				return eventoWS{}, fmt.Errorf("timeout (%v) esperando tipo=%s usuario=%s en %s", timeout, tipo, usuario, c.nombre)
			}
		}
	}

	evOnline, err := esperarEvento(bob, "usuario_en_linea", "Alice", 3*time.Second)
	if err != nil {
		log.Fatalf("%v", err)
	}
	fmt.Printf("[PRESENCIA OK] Bob (instancia=%s) recibió %s de %s\n", bob.instancia, evOnline.Tipo, evOnline.Usuario)

	// 2. Alice envía 5 heartbeats espaciados 2 s (10 s total)
	fmt.Println("[HEARTBEAT] Alice enviando 5 heartbeats cada 2 s...")
	var tUltimoHeartbeat time.Time
	for i := 1; i <= 5; i++ {
		if err := alice.conn.WriteJSON(map[string]any{"tipo": "heartbeat"}); err != nil {
			log.Fatalf("heartbeat #%d fallo: %v", i, err)
		}
		tUltimoHeartbeat = time.Now()
		if i == 1 {
			time.Sleep(150 * time.Millisecond)
			// Snapshot REST vía gateway GET /api/presencia/{salaId}
			if resp, gerr := http.Get(httpBase + "/api/presencia/" + sala.ID); gerr == nil {
				body, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				fmt.Printf("[GET /api/presencia/%s] HTTP %d -> %s\n", sala.ID, resp.StatusCode, strings.TrimSpace(string(body)))
			}
		}
		if i < 5 {
			time.Sleep(2 * time.Second)
		}
	}

	// 3. Carol entra a la misma sala (chat-server-2) y envía 5 eventos typing en <1s
	carol, err := conectar("ws://localhost:8092", "Carol", sala.ID)
	if err != nil {
		log.Fatalf("Carol fallo: %v", err)
	}
	fmt.Printf("[CONECTADO] Carol en instancia=%s (sala=%s)\n", carol.instancia, sala.ID)
	time.Sleep(250 * time.Millisecond)

	// Vaciar eventos pendientes en Alice antes de medir typing
	vaciar := func(c *clientePrueba) {
		for {
			select {
			case <-c.mensajes:
			default:
				return
			}
		}
	}
	vaciar(alice)

	fmt.Println("[TYPING] Carol enviando 5 eventos typing en <1s...")
	tPrimerTecleo := time.Now()
	tUltimoSetTyping := tPrimerTecleo
	var tUltimoEventoTyping time.Time
	for i := 1; i <= 5; i++ {
		if err := carol.conn.WriteJSON(map[string]any{"tipo": "typing"}); err != nil {
			log.Fatalf("typing #%d fallo: %v", i, err)
		}
		tUltimoEventoTyping = time.Now()
		if i < 5 {
			time.Sleep(100 * time.Millisecond)
		}
	}

	// Inspeccionar claves Redis durante la prueba (antes de que venza el TTL de 3s)
	imprimirClavesRedis("DURANTE LA PRUEBA (Alice + Bob + Carol typing activo)")

	// Contar cuántos usuario_escribiendo de Carol recibe Alice durante ~1 segundo
	contTyping := 0
	var evStop eventoWS
	recibioStop := false
	ventana := time.After(900 * time.Millisecond)
loopVentana:
	for {
		select {
		case ev := <-alice.mensajes:
			if ev.Tipo == "usuario_escribiendo" && ev.Usuario == "Carol" {
				contTyping++
			}
			if ev.Tipo == "usuario_dejo_escribir" && ev.Usuario == "Carol" {
				evStop = ev
				recibioStop = true
			}
		case <-ventana:
			break loopVentana
		}
	}
	fmt.Printf("[TYPING THROTTLE OK] Alice recibió %d evento(s) 'usuario_escribiendo' de Carol en <1s (esperado: 1)\n", contTyping)
	if contTyping != 1 {
		log.Fatalf("throttling falló: esperaba 1 usuario_escribiendo, obtuve %d", contTyping)
	}

	// Esperar a que expire typing:{sala}:Carol (TTL 3s) -> Alice recibe usuario_dejo_escribir
	if !recibioStop {
		evStop, err = esperarEvento(alice, "usuario_dejo_escribir", "Carol", 5*time.Second)
		if err != nil {
			log.Fatalf("%v", err)
		}
	}
	desdeUltimoSet := evStop.recibidoEn.Sub(tUltimoSetTyping).Seconds()
	desdeUltimoEvento := evStop.recibidoEn.Sub(tUltimoEventoTyping).Seconds()
	desdePrimerTecleo := evStop.recibidoEn.Sub(tPrimerTecleo).Seconds()
	fmt.Printf("[TYPING EXPIRADO OK] Alice recibió %s de %s tras %.1fs desde el último SET a Redis (%.1fs desde el primer tecleo)\n",
		evStop.Tipo, evStop.Usuario, desdeUltimoSet, desdePrimerTecleo)
	fmt.Printf("  - último SET a Redis -> usuario_dejo_escribir: %.1fs (TTL real ~3.0s)\n", desdeUltimoSet)
	fmt.Printf("  - último evento typing del cliente -> usuario_dejo_escribir: %.1fs\n", desdeUltimoEvento)

	// Desconexión limpia de Carol (dispara DEL presence:Carol)
	_ = carol.conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "bye"))
	_ = carol.conn.Close()
	time.Sleep(300 * time.Millisecond)

	// 4. Alice detiene heartbeats y cierra ABRUPTAMENTE su socket TCP (sin close frame WebSocket).
	// Nota: los 30s de expiración de presence se miden desde el último heartbeat (SET ... EX 30),
	// no desde el cierre del socket.
	vaciar(bob)
	fmt.Println("[CIERRE ABRUPTO] Alice detiene heartbeats y cierra TCP abruptamente...")
	fmt.Println("[NOTA TTL] Los 30s de expiración de presence se miden desde el último heartbeat (SET ... EX 30), no desde el cierre del socket.")
	tAbrupto := time.Now()
	_ = alice.conn.UnderlyingConn().Close()

	evOffline, err := esperarEvento(bob, "usuario_fuera_linea", "Alice", 35*time.Second)
	if err != nil {
		log.Fatalf("%v", err)
	}
	fmt.Printf("[PRESENCIA EXPIRADA OK] Bob (instancia=%s) recibió %s de %s:\n",
		bob.instancia, evOffline.Tipo, evOffline.Usuario)
	fmt.Printf("  - último heartbeat de Alice -> usuario_fuera_linea: %.1fs (TTL real ~30.0s)\n",
		evOffline.recibidoEn.Sub(tUltimoHeartbeat).Seconds())
	fmt.Printf("  - cierre del socket de Alice -> usuario_fuera_linea: %.1fs (lo que ve el cliente)\n",
		evOffline.recibidoEn.Sub(tAbrupto).Seconds())

	imprimirClavesRedis("DESPUÉS DE EXPIRACIÓN DE ALICE Y TYPING")
}

func imprimirClavesRedis(titulo string) {
	fmt.Printf("--- REDIS KEYS/TTL: %s ---\n", titulo)
	outP, _ := exec.Command("docker", "exec", "redis", "redis-cli", "KEYS", "presence:*").CombinedOutput()
	outT, _ := exec.Command("docker", "exec", "redis", "redis-cli", "KEYS", "typing:*").CombinedOutput()
	fmt.Printf("KEYS presence:*:\n%s", string(outP))
	for _, linea := range strings.Split(strings.TrimSpace(string(outP)), "\n") {
		k := strings.TrimSpace(linea)
		if k == "" {
			continue
		}
		ttl, _ := exec.Command("docker", "exec", "redis", "redis-cli", "TTL", k).CombinedOutput()
		fmt.Printf("  TTL %s = %ss\n", k, strings.TrimSpace(string(ttl)))
	}
	fmt.Printf("KEYS typing:*:\n%s", string(outT))
	for _, linea := range strings.Split(strings.TrimSpace(string(outT)), "\n") {
		k := strings.TrimSpace(linea)
		if k == "" {
			continue
		}
		ttl, _ := exec.Command("docker", "exec", "redis", "redis-cli", "TTL", k).CombinedOutput()
		fmt.Printf("  TTL %s = %ss\n", k, strings.TrimSpace(string(ttl)))
	}
}

func ejecutarEnvioSimple(wsBase, salaID, usuario, prefijo string, cantidad int) {
	if salaID == "" {
		log.Fatalf("-sala es obligatorio cuando se usa -enviar")
	}
	c, err := conectar(wsBase, usuario, salaID)
	if err != nil {
		log.Fatalf("error conectando %s: %v", usuario, err)
	}
	defer func() {
		_ = c.conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "fin"))
		_ = c.conn.Close()
	}()
	time.Sleep(150 * time.Millisecond)

	for i := 1; i <= cantidad; i++ {
		texto := fmt.Sprintf("%s-%d", prefijo, i)
		if err := c.conn.WriteJSON(map[string]any{
			"tipo":                "mensaje",
			"contenido":           texto,
			"notificacion_activa": true,
		}); err != nil {
			log.Fatalf("error enviando #%d: %v", i, err)
		}
		deadline := time.After(3 * time.Second)
		recibido := false
		for !recibido {
			select {
			case ev := <-c.mensajes:
				if ev.Tipo == "mensaje" && ev.Contenido == texto {
					fmt.Printf("[ENVIADO %d/%d] eventId=%s usuario=%s sala=%s contenido=%q\n",
						i, cantidad, ev.EventID, ev.Usuario, ev.SalaID, ev.Contenido)
					recibido = true
				}
			case <-deadline:
				log.Fatalf("timeout esperando confirmación Redis del mensaje %q", texto)
			}
		}
	}
}

func ejecutarPruebaCaidaGateway(httpBase, wsBase string) {
	sala, err := crearSala(httpBase, "Sala-Caida-GW-"+time.Now().Format("150405"), "Alice")
	if err != nil {
		log.Fatalf("error creando sala: %v", err)
	}
	fmt.Printf("[SALA CAIDA GW] id=%s\n", sala.ID)

	conectarEnGateway := func(usuario, gwObjetivo string) *clientePrueba {
		for intento := 0; intento < 6; intento++ {
			c, err := conectar(wsBase, usuario, sala.ID)
			if err != nil {
				log.Fatalf("%s fallo conectando vía HAProxy: %v", usuario, err)
			}
			if c.gateway == gwObjetivo {
				return c
			}
			_ = c.conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "rebalance"))
			_ = c.conn.Close()
			time.Sleep(100 * time.Millisecond)
		}
		log.Fatalf("no se pudo conectar %s a %s vía HAProxy", usuario, gwObjetivo)
		return nil
	}

	alice := conectarEnGateway("Alice", "gateway-1")
	bob := conectarEnGateway("Bob", "gateway-2")
	defer func() {
		_ = bob.conn.Close()
	}()
	fmt.Printf("[HANDSHAKE] Alice -> %s | X-Gateway=%s | X-Instance=%s\n", alice.status, alice.gateway, alice.instancia)
	fmt.Printf("[HANDSHAKE] Bob   -> %s | X-Gateway=%s | X-Instance=%s\n", bob.status, bob.gateway, bob.instancia)

	esperarContenido := func(c *clientePrueba, contenido string) eventoWS {
		deadline := time.After(4 * time.Second)
		for {
			select {
			case ev := <-c.mensajes:
				if ev.Contenido == contenido {
					return ev
				}
			case <-deadline:
				log.Fatalf("timeout esperando %q en %s", contenido, c.nombre)
			}
		}
	}

	// Mantener conexiones abiertas >10s a través de HAProxy para validar timeout tunnel
	fmt.Println("[TUNEL WS] Manteniendo conexiones abiertas 11s a través de HAProxy...")
	if err := alice.conn.WriteJSON(map[string]any{"tipo": "mensaje", "contenido": "antes-11s"}); err != nil {
		log.Fatalf("error enviando antes-11s: %v", err)
	}
	evAntes := esperarContenido(bob, "antes-11s")
	fmt.Printf("[TUNEL OK] Bob recibió %q vía %s antes de la espera\n", evAntes.Contenido, bob.gateway)

	time.Sleep(11 * time.Second)

	if err := alice.conn.WriteJSON(map[string]any{"tipo": "mensaje", "contenido": "despues-11s"}); err != nil {
		log.Fatalf("error enviando despues-11s: %v", err)
	}
	evDespues := esperarContenido(bob, "despues-11s")
	fmt.Printf("[TUNEL >10s OK] Bob recibió %q tras 11s sin corte por timeout de HAProxy\n", evDespues.Contenido)

	// Detener api-gateway-1
	fmt.Println("[CAIDA GW] Ejecutando: docker compose stop api-gateway-1")
	if out, err := exec.Command("docker", "compose", "stop", "api-gateway-1").CombinedOutput(); err != nil {
		log.Fatalf("stop api-gateway-1 fallo: %v (%s)", err, string(out))
	}

	select {
	case cerr := <-alice.cerrado:
		fmt.Printf("[ESPERADO] Alice (conectada a gateway-1) vio cierre de conexión: %v\n", cerr)
	case <-time.After(5 * time.Second):
		log.Fatalf("Alice no vio cierre tras detener api-gateway-1")
	}

	// Bob (en gateway-2) sigue enviando y recibiendo mensajes normalmente
	if err := bob.conn.WriteJSON(map[string]any{"tipo": "mensaje", "contenido": "bob-sigue-operando"}); err != nil {
		log.Fatalf("Bob (gateway-2) falló tras caer gateway-1: %v", err)
	}
	evBob := esperarContenido(bob, "bob-sigue-operando")
	fmt.Printf("[RESILIENCIA GW OK] Bob (conectado a %s) sigue operando y recibió %q\n", bob.gateway, evBob.Contenido)

	// Reiniciar api-gateway-1 y reconectar a Alice vía HAProxy
	fmt.Println("[RECUPERACION GW] Ejecutando: docker compose start api-gateway-1")
	if out, err := exec.Command("docker", "compose", "start", "api-gateway-1").CombinedOutput(); err != nil {
		log.Fatalf("start api-gateway-1 fallo: %v (%s)", err, string(out))
	}
	time.Sleep(6 * time.Second)

	alice2, err := conectar(wsBase, "Alice", sala.ID)
	if err != nil {
		log.Fatalf("Alice reconexión vía HAProxy fallo: %v", err)
	}
	defer alice2.conn.Close()
	fmt.Printf("[RECONEXION] Alice -> %s | X-Gateway=%s | X-Instance=%s\n", alice2.status, alice2.gateway, alice2.instancia)
	time.Sleep(200 * time.Millisecond)

	if err := alice2.conn.WriteJSON(map[string]any{"tipo": "mensaje", "contenido": "alice-reconnected"}); err != nil {
		log.Fatalf("Alice reconectada falló al enviar: %v", err)
	}
	evFinal := esperarContenido(bob, "alice-reconnected")
	fmt.Printf("[RECUPERACION COMPLETA OK] Bob (%s) recibió %q de Alice (%s)\n", bob.gateway, evFinal.Contenido, alice2.gateway)
}
