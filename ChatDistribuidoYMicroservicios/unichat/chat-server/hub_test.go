package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type setCall struct {
	clave string
	valor string
	ttl   time.Duration
}

type publishCall struct {
	canal   string
	payload []byte
}

type mockBroker struct {
	mu           sync.Mutex
	subscribes   []string
	unsubscribes []string
	publishes    []publishCall
	sets         []setCall
	dels         []string
	kv           map[string]string
	onPublish    func(canal string, payload []byte)
}

func (m *mockBroker) Subscribe(_ context.Context, canales ...string) error {
	m.mu.Lock()
	m.subscribes = append(m.subscribes, canales...)
	m.mu.Unlock()
	return nil
}

func (m *mockBroker) Unsubscribe(_ context.Context, canales ...string) error {
	m.mu.Lock()
	m.unsubscribes = append(m.unsubscribes, canales...)
	m.mu.Unlock()
	return nil
}

func (m *mockBroker) Publish(_ context.Context, canal string, payload []byte) error {
	copia := append([]byte(nil), payload...)
	m.mu.Lock()
	m.publishes = append(m.publishes, publishCall{canal: canal, payload: copia})
	cb := m.onPublish
	m.mu.Unlock()

	if cb != nil {
		cb(canal, copia)
	}
	return nil
}

func (m *mockBroker) SetTTL(_ context.Context, clave, valor string, ttl time.Duration) error {
	m.mu.Lock()
	m.sets = append(m.sets, setCall{clave: clave, valor: valor, ttl: ttl})
	if m.kv == nil {
		m.kv = make(map[string]string)
	}
	m.kv[clave] = valor
	m.mu.Unlock()
	return nil
}

func (m *mockBroker) Existe(_ context.Context, clave string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.kv == nil {
		return true, nil
	}
	_, ok := m.kv[clave]
	return ok, nil
}

func (m *mockBroker) Del(_ context.Context, clave string) error {
	m.mu.Lock()
	m.dels = append(m.dels, clave)
	if m.kv != nil {
		delete(m.kv, clave)
	}
	m.mu.Unlock()
	return nil
}

func (m *mockBroker) AcquireDedup(_ context.Context, _ string, _ time.Duration) bool {
	return true
}

func (m *mockBroker) ScanPresencia(_ context.Context, salaID string) ([]PresenciaItem, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var res []PresenciaItem
	for k, v := range m.kv {
		if !strings.HasPrefix(k, prefijoClavePresenciaSala) || v != salaID {
			continue
		}
		usuario := strings.TrimPrefix(k, prefijoClavePresenciaSala)
		rawPres, ok := m.kv[ClavePresencia(usuario)]
		if !ok {
			continue
		}
		var vp ValorPresencia
		_ = json.Unmarshal([]byte(rawPres), &vp)
		res = append(res, PresenciaItem{
			Usuario:       usuario,
			Instancia:     vp.Instancia,
			ActualizadoEn: vp.ActualizadoEn,
			TTLSegundos:   30,
		})
	}
	return res, nil
}

func (m *mockBroker) Estado() string { return EstadoConectado }

func (m *mockBroker) contarSetsPrefijo(prefijo string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, s := range m.sets {
		if strings.HasPrefix(s.clave, prefijo) {
			n++
		}
	}
	return n
}

func (m *mockBroker) publicacionesEnCanal(canal string) []publishCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	var res []publishCall
	for _, p := range m.publishes {
		if p.canal == canal {
			res = append(res, p)
		}
	}
	return res
}

type mockRabbit struct {
	mu       sync.Mutex
	mensajes [][]byte
}

func (m *mockRabbit) Publicar(_ context.Context, payload []byte) error {
	m.mu.Lock()
	m.mensajes = append(m.mensajes, append([]byte(nil), payload...))
	m.mu.Unlock()
	return nil
}

func (m *mockRabbit) Estado() string { return EstadoConectado }

func TestCicloSuscripcionRedisSinHuerfanas(t *testing.T) {
	broker := &mockBroker{}
	rabbit := &mockRabbit{}
	hub := NuevoHub("chat-server-1", broker, rabbit)
	ctx := context.Background()

	c1 := NuevoCliente("alice", "sala-A")
	c2 := NuevoCliente("bob", "sala-A")

	// Primer cliente -> SUBSCRIBE a los 3 canales de sala-A (sala, presence, typing)
	if err := hub.Registrar(ctx, c1); err != nil {
		t.Fatalf("error registrando c1: %v", err)
	}
	if len(broker.subscribes) != 3 {
		t.Fatalf("esperaba 3 canales suscritos para sala-A, obtuve %v", broker.subscribes)
	}

	// Segundo cliente en la misma sala -> NO re-suscribe
	if err := hub.Registrar(ctx, c2); err != nil {
		t.Fatalf("error registrando c2: %v", err)
	}
	if len(broker.subscribes) != 3 {
		t.Fatalf("no debía re-suscribir con segundo cliente, subscribes=%v", broker.subscribes)
	}

	// Desconexión del primero -> NO UNSUBSCRIBE
	if err := hub.Desregistrar(ctx, c1, true); err != nil {
		t.Fatalf("error desregistrando c1: %v", err)
	}
	if len(broker.unsubscribes) != 0 {
		t.Fatalf("no debía desuscribir mientras quede c2, unsubscribes=%v", broker.unsubscribes)
	}

	// Desconexión del último -> UNSUBSCRIBE de los 3 canales
	if err := hub.Desregistrar(ctx, c2, true); err != nil {
		t.Fatalf("error desregistrando c2: %v", err)
	}
	if len(broker.unsubscribes) != 3 {
		t.Fatalf("esperaba 3 canales desuscritos para sala-A, obtuve %v", broker.unsubscribes)
	}
}

func TestPublicarSinEcoLocalYEntregaViaRedis(t *testing.T) {
	broker := &mockBroker{}
	rabbit := &mockRabbit{}
	hub := NuevoHub("chat-server-1", broker, rabbit)
	ctx := context.Background()

	c1 := NuevoCliente("alice", "sala-A")
	if err := hub.Registrar(ctx, c1); err != nil {
		t.Fatalf("error registrando c1: %v", err)
	}

	// Publicar sin simular retorno de Redis -> el cliente NO debe recibir eco local
	ev, err := hub.PublicarMensaje(ctx, c1, MensajeEntrante{Tipo: "mensaje", Contenido: "hola"})
	if err != nil {
		t.Fatalf("error publicando: %v", err)
	}
	select {
	case msg := <-c1.Enviar:
		t.Fatalf("no debía haber eco local antes de Redis, recibí: %s", string(msg))
	default:
	}

	pubsSala := broker.publicacionesEnCanal("chat:sala:sala-A")
	if len(pubsSala) != 1 {
		t.Fatalf("esperaba 1 publicación en chat:sala:sala-A, obtuve %d", len(pubsSala))
	}
	if len(rabbit.mensajes) != 1 {
		t.Fatalf("esperaba 1 evento en RabbitMQ, obtuve %d", len(rabbit.mensajes))
	}

	// Al devolverlo Redis -> el cliente lo recibe una sola vez
	hub.EntregarDesdeRedis("chat:sala:sala-A", pubsSala[0].payload)
	select {
	case msg := <-c1.Enviar:
		var recibido EventoChat
		if err := json.Unmarshal(msg, &recibido); err != nil {
			t.Fatalf("JSON inválido: %v", err)
		}
		if recibido.EventID != ev.EventID || recibido.Contenido != "hola" || recibido.Instancia != "chat-server-1" || recibido.Tipo != "mensaje" {
			t.Fatalf("evento entregado inesperado: %+v", recibido)
		}
	case <-time.After(time.Second):
		t.Fatalf("no llegó mensaje entregado desde Redis")
	}
}

func TestExpiracionTypingPublicaDejoDeEscribir(t *testing.T) {
	broker := &mockBroker{}
	hub := NuevoHub("chat-server-1", broker, nil)

	// Emular evento keyspace de expiración de typing:{sala}:{usuario} (sin consultar hub)
	hub.ProcesarExpiracion(context.Background(), "typing:sala-xyz:carol")

	pubs := broker.publicacionesEnCanal("chat:typing:sala-xyz")
	if len(pubs) != 1 {
		t.Fatalf("esperaba 1 publicación en chat:typing:sala-xyz, obtuve %d", len(pubs))
	}
	var ev EventoTyping
	if err := json.Unmarshal(pubs[0].payload, &ev); err != nil {
		t.Fatalf("JSON inválido: %v", err)
	}
	if ev.Tipo != "usuario_dejo_escribir" || ev.Usuario != "carol" {
		t.Fatalf("evento inesperado tras expiración de typing: %+v", ev)
	}
}

func TestThrottlingTypingSoloUnSetPorSegundo(t *testing.T) {
	broker := &mockBroker{}
	hub := NuevoHub("chat-server-1", broker, nil)
	reloj := time.Date(2026, 12, 3, 21, 0, 0, 0, time.UTC)
	hub.ahora = func() time.Time { return reloj }

	c := NuevoCliente("carol", "sala-A")
	ctx := context.Background()

	// 5 eventos consecutivos en <1s (cada 150ms) -> solo 1 SET en Redis y 1 publish
	for i := 0; i < 5; i++ {
		if _, err := hub.RegistrarTyping(ctx, c); err != nil {
			t.Fatalf("error en RegistrarTyping #%d: %v", i+1, err)
		}
		reloj = reloj.Add(150 * time.Millisecond)
	}

	if sets := broker.contarSetsPrefijo("typing:"); sets != 1 {
		t.Fatalf("esperaba exactamente 1 SET typing en <1s, obtuve %d", sets)
	}
	if pubs := broker.publicacionesEnCanal("chat:typing:sala-A"); len(pubs) != 1 {
		t.Fatalf("esperaba exactamente 1 publish usuario_escribiendo en <1s, obtuve %d", len(pubs))
	}

	// Pasado >=1s desde el primer SET -> permite una segunda escritura
	reloj = reloj.Add(500 * time.Millisecond) // total +1.25s desde el primer SET
	escrito, err := hub.RegistrarTyping(ctx, c)
	if err != nil || !escrito {
		t.Fatalf("esperaba permitir segundo SET tras >=1s (escrito=%v, err=%v)", escrito, err)
	}
	if sets := broker.contarSetsPrefijo("typing:"); sets != 2 {
		t.Fatalf("esperaba 2 SET typing tras avanzar >1s, obtuve %d", sets)
	}
}

func TestExpiracionPresenciaConHubLocalYRemoto(t *testing.T) {
	broker := &mockBroker{}
	hub := NuevoHub("chat-server-1", broker, nil)
	ctx := context.Background()

	// 1. Cuando X NO está en el hub local -> no publica offline
	hub.ProcesarExpiracion(ctx, "presence:desconocido")
	if len(broker.publishes) != 0 {
		t.Fatalf("no debía publicar offline para usuario no local, publishes=%d", len(broker.publishes))
	}

	// 2. Cuando Alice SÍ está en el hub local -> publica usuario_fuera_linea a chat:presence:{sala}
	alice := NuevoCliente("alice", "sala-A")
	if err := hub.Registrar(ctx, alice); err != nil {
		t.Fatalf("error registrando alice: %v", err)
	}

	hub.ProcesarExpiracion(ctx, "presence:alice")

	pubs := broker.publicacionesEnCanal("chat:presence:sala-A")
	if len(pubs) != 2 { // 1 usuario_en_linea + 1 usuario_fuera_linea
		t.Fatalf("esperaba 2 publicaciones en chat:presence:sala-A (online + offline), obtuve %d", len(pubs))
	}
	var ev EventoPresencia
	if err := json.Unmarshal(pubs[1].payload, &ev); err != nil {
		t.Fatalf("JSON inválido: %v", err)
	}
	if ev.Tipo != "usuario_fuera_linea" || ev.Usuario != "alice" {
		t.Fatalf("esperaba usuario_fuera_linea para alice, obtuve %+v", ev)
	}
}

func TestHandshakeValidacionYUpgradeWebSocket(t *testing.T) {
	broker := &mockBroker{}
	rabbit := &mockRabbit{}
	hub := NuevoHub("chat-server-test", broker, rabbit)
	broker.onPublish = func(canal string, payload []byte) {
		hub.EntregarDesdeRedis(canal, payload)
	}

	mux := http.NewServeMux()
	NuevoServidorChat("chat-server-test", hub, broker, rabbit).Registrar(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	// 1. Sin usuario -> 400
	resp1, err := http.Get(srv.URL + "/ws?sala=sala-A")
	if err != nil {
		t.Fatalf("error GET sin usuario: %v", err)
	}
	resp1.Body.Close()
	if resp1.StatusCode != http.StatusBadRequest {
		t.Fatalf("esperaba 400 sin usuario, obtuve %d", resp1.StatusCode)
	}

	// 2. Sin sala -> 400
	resp2, err := http.Get(srv.URL + "/ws?usuario=alice")
	if err != nil {
		t.Fatalf("error GET sin sala: %v", err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusBadRequest {
		t.Fatalf("esperaba 400 sin sala, obtuve %d", resp2.StatusCode)
	}

	// 3. Con ambos + upgrade WebSocket -> 101 Switching Protocols
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws?usuario=alice&sala=sala-A"
	conn, resp3, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("error en upgrade WebSocket: %v", err)
	}
	defer conn.Close()

	if resp3.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("esperaba 101 Switching Protocols, obtuve %d", resp3.StatusCode)
	}
	if resp3.Header.Get("X-Instance") != "chat-server-test" {
		t.Fatalf("esperaba X-Instance=chat-server-test, obtuve %q", resp3.Header.Get("X-Instance"))
	}

	if err := conn.WriteJSON(MensajeEntrante{Tipo: "mensaje", Contenido: "prueba-ws"}); err != nil {
		t.Fatalf("error enviando mensaje WS: %v", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	for {
		var raw map[string]any
		if err := conn.ReadJSON(&raw); err != nil {
			t.Fatalf("error leyendo respuesta WS: %v", err)
		}
		if raw["tipo"] == "mensaje" {
			if raw["contenido"] != "prueba-ws" || raw["usuario"] != "alice" || raw["salaId"] != "sala-A" {
				t.Fatalf("mensaje recibido inesperado: %+v", raw)
			}
			break
		}
	}
}

func TestNotificacionActivaDesdeMsSalasIgnoraCliente(t *testing.T) {
	var hits atomic.Int32
	srvSalas := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path != "/api/salas/sala-uuid-1" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":                  "sala-uuid-1",
			"nombre":              "Sistemas Distribuidos",
			"notificacion_activa": false,
		})
	}))
	defer srvSalas.Close()

	broker := &mockBroker{}
	rabbit := &mockRabbit{}
	hub := NuevoHub("chat-server-1", broker, rabbit)
	hub.SetProveedorSalas(NuevoClienteSalasHTTP(srvSalas.URL))
	ctx := context.Background()

	c := NuevoCliente("alice", "sala-uuid-1")
	if err := hub.Registrar(ctx, c); err != nil {
		t.Fatalf("error registrando cliente: %v", err)
	}

	// El cliente intenta forzar notificacion_activa=true, pero ms-salas dice false.
	ev1, err := hub.PublicarMensaje(ctx, c, MensajeEntrante{
		Tipo:               "mensaje",
		Contenido:          "intento-trampear-flag",
		NotificacionActiva: true,
	})
	if err != nil {
		t.Fatalf("error publicando mensaje 1: %v", err)
	}
	if ev1.NotificacionActiva {
		t.Fatalf("esperaba notificacion_activa=false desde ms-salas, obtuve true")
	}
	if ev1.SalaNombre != "Sistemas Distribuidos" {
		t.Fatalf("esperaba SalaNombre='Sistemas Distribuidos', obtuve %q", ev1.SalaNombre)
	}

	// Segunda publicación dentro de 30s debe usar caché (sin llamar de nuevo a ms-salas).
	ev2, err := hub.PublicarMensaje(ctx, c, MensajeEntrante{
		Tipo:               "mensaje",
		Contenido:          "segundo-mensaje",
		NotificacionActiva: true,
	})
	if err != nil {
		t.Fatalf("error publicando mensaje 2: %v", err)
	}
	if ev2.NotificacionActiva {
		t.Fatalf("esperaba notificacion_activa=false desde caché")
	}
	if hits.Load() != 1 {
		t.Fatalf("esperaba 1 sola consulta HTTP a ms-salas por caché de 30s, obtuve %d", hits.Load())
	}

	if len(rabbit.mensajes) != 2 {
		t.Fatalf("esperaba 2 eventos en RabbitMQ, obtuve %d", len(rabbit.mensajes))
	}
	var payloadRabbit EventoChat
	if err := json.Unmarshal(rabbit.mensajes[0], &payloadRabbit); err != nil {
		t.Fatalf("JSON inválido en RabbitMQ: %v", err)
	}
	if payloadRabbit.NotificacionActiva {
		t.Fatalf("payload en RabbitMQ debía llevar notificacion_activa=false, obtuve true")
	}
}

func TestPresenciaFiltradaPorSala(t *testing.T) {
	broker := &mockBroker{}
	hub := NuevoHub("chat-server-1", broker, nil)
	ctx := context.Background()

	// 2 usuarios en sala-A y 1 en sala-B
	for _, par := range [][2]string{{"alice", "sala-A"}, {"bob", "sala-A"}, {"carol", "sala-B"}} {
		if err := hub.Registrar(ctx, NuevoCliente(par[0], par[1])); err != nil {
			t.Fatalf("error registrando %s: %v", par[0], err)
		}
	}

	mux := http.NewServeMux()
	NuevoServidorChat("chat-server-1", hub, broker, nil).Registrar(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	consultar := func(sala string) []PresenciaItem {
		resp, err := http.Get(srv.URL + "/api/presencia/" + sala)
		if err != nil {
			t.Fatalf("GET /api/presencia/%s fallo: %v", sala, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status inesperado %d", resp.StatusCode)
		}
		var body struct {
			SalaID          string          `json:"salaId"`
			UsuariosEnLinea []PresenciaItem `json:"usuariosEnLinea"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatalf("JSON inválido: %v", err)
		}
		return body.UsuariosEnLinea
	}

	enA := consultar("sala-A")
	if len(enA) != 2 {
		t.Fatalf("esperaba 2 usuarios en sala-A, obtuve %d: %+v", len(enA), enA)
	}
	enB := consultar("sala-B")
	if len(enB) != 1 || enB[0].Usuario != "carol" {
		t.Fatalf("esperaba solo a carol en sala-B, obtuve %+v", enB)
	}
}
