package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestRoundRobinAlternaABABYPreservaPathYQuery(t *testing.T) {
	var pathRecibido, queryRecibido string
	var reqIDsA []string

	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pathRecibido = r.URL.Path
		queryRecibido = r.URL.RawQuery
		reqIDsA = append(reqIDsA, r.Header.Get(HeaderRequestID))
		w.Header().Set("X-Instance", "A")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("A"))
	}))
	defer srvA.Close()

	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Instance", "B")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("B"))
	}))
	defer srvB.Close()

	gw, err := NuevoGateway(Config{
		Instancia: "gateway-test",
		Usuarios:  []string{srvA.URL, srvB.URL},
	})
	if err != nil {
		t.Fatalf("error creando gateway: %v", err)
	}

	esperado := []string{"A", "B", "A", "B"}
	for i, exp := range esperado {
		req := httptest.NewRequest(http.MethodGet, "/api/usuarios/health?probe=1", nil)
		if i == 0 {
			req.Header.Set(HeaderRequestID, "req-personalizado-123")
		}
		rec := httptest.NewRecorder()
		gw.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("request %d: esperaba 200, obtuve %d", i+1, rec.Code)
		}
		if rec.Body.String() != exp {
			t.Fatalf("request %d: esperaba %q, obtuve %q", i+1, exp, rec.Body.String())
		}
		if rec.Header().Get("X-Instance") != exp {
			t.Fatalf("request %d: esperaba X-Instance=%q, obtuve %q", i+1, exp, rec.Header().Get("X-Instance"))
		}
		if rec.Header().Get(HeaderRequestID) == "" {
			t.Fatalf("request %d: esperaba header X-Request-Id", i+1)
		}
	}

	if pathRecibido != "/api/usuarios/health" || queryRecibido != "probe=1" {
		t.Fatalf("path/query no preservados: path=%q query=%q", pathRecibido, queryRecibido)
	}
	if len(reqIDsA) != 2 || reqIDsA[0] != "req-personalizado-123" || reqIDsA[1] == "" {
		t.Fatalf("X-Request-Id no propagado/generado correctamente: %v", reqIDsA)
	}
}

func TestUpstreamACaidoBSanoRetryYCooldown(t *testing.T) {
	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	urlA := srvA.URL
	srvA.Close() // A caído desde el inicio

	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Instance", "B")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("B"))
	}))
	defer srvB.Close()

	gw, err := NuevoGateway(Config{
		Instancia: "gateway-test",
		Usuarios:  []string{urlA, srvB.URL},
	})
	if err != nil {
		t.Fatalf("error creando gateway: %v", err)
	}

	// 4 requests consecutivos: los 3 primeros que tocan A reintentan en B (-> 200) y abren el breaker de A.
	// El 4to ya omite A (en cooldown) y responde 200 directo desde B.
	for i := 1; i <= 6; i++ {
		rec := httptest.NewRecorder()
		gw.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/usuarios/health", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d: esperaba 200 (por retry o breaker abierto), obtuve %d: %s", i, rec.Code, rec.Body.String())
		}
		if rec.Header().Get("X-Instance") != "B" {
			t.Fatalf("request %d: esperaba X-Instance=B, obtuve %q", i, rec.Header().Get("X-Instance"))
		}
	}

	// Verificar que A quedó exactamente en failCount=3 (no se volvió a intentar tras abrirse el breaker).
	if fc := gw.usuarios.FailCount(urlA); fc != 3 {
		t.Fatalf("esperaba failCount=3 en A (en cooldown sin nuevos intentos), obtuve %d", fc)
	}
}

func TestAmbosUpstreamsCaidosDevuelve503EnCooldown(t *testing.T) {
	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	urlA := srvA.URL
	srvA.Close()

	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	urlB := srvB.URL
	srvB.Close()

	gw, err := NuevoGateway(Config{
		Instancia: "gateway-test",
		Usuarios:  []string{urlA, urlB},
	})
	if err != nil {
		t.Fatalf("error creando gateway: %v", err)
	}

	// Primeros 3 requests fallan en ambos upstreams (cada request intenta A y B) -> ambos alcanzan failCount=3 y entran en cooldown.
	for i := 1; i <= 3; i++ {
		rec := httptest.NewRecorder()
		gw.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/usuarios/health", nil))
		if rec.Code != http.StatusBadGateway {
			t.Fatalf("request %d: esperaba 502 antes de completar cooldown, obtuve %d", i, rec.Code)
		}
	}

	// 4to request: ambos están en cooldown -> 503 sin_upstreams_disponibles (no 502).
	rec4 := httptest.NewRecorder()
	gw.ServeHTTP(rec4, httptest.NewRequest(http.MethodGet, "/api/usuarios/health", nil))
	if rec4.Code != http.StatusServiceUnavailable {
		t.Fatalf("esperaba 503 cuando ambos están en cooldown, obtuve %d: %s", rec4.Code, rec4.Body.String())
	}
	var body map[string]string
	if err := json.Unmarshal(rec4.Body.Bytes(), &body); err != nil {
		t.Fatalf("error decodificando 503: %v", err)
	}
	if body["error"] != "sin_upstreams_disponibles" {
		t.Fatalf("esperaba sin_upstreams_disponibles, obtuve %v", body)
	}
}

func TestRecuperacionHalfOpenYResetDeContador(t *testing.T) {
	var aCaido atomic.Bool
	aCaido.Store(true)

	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if aCaido.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("X-Instance", "A")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("A"))
	}))
	defer srvA.Close()

	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Instance", "B")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("B"))
	}))
	defer srvB.Close()

	gw, err := NuevoGateway(Config{
		Instancia: "gateway-test",
		Usuarios:  []string{srvA.URL, srvB.URL},
	})
	if err != nil {
		t.Fatalf("error creando gateway: %v", err)
	}

	tiempoActual := time.Now()
	gw.usuarios.ahora = func() time.Time { return tiempoActual }

	// Provocar 3 fallos 500 en A para abrir el circuit breaker de A.
	for i := 0; i < 6; i++ {
		rec := httptest.NewRecorder()
		gw.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/usuarios/health", nil))
	}
	if fc := gw.usuarios.FailCount(srvA.URL); fc != 3 {
		t.Fatalf("esperaba failCount=3 tras abrir breaker de A, obtuve %d", fc)
	}

	// A se recupera y expira el cooldown de 10s.
	aCaido.Store(false)
	tiempoActual = tiempoActual.Add(11 * time.Second)

	// Los 6 requests siguientes deben devolver todos 200 y resetear el contador de A a 0.
	vioA := false
	vioB := false
	for i := 1; i <= 6; i++ {
		rec := httptest.NewRecorder()
		gw.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/usuarios/health", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("post-recuperación request %d: esperaba 200, obtuve %d", i, rec.Code)
		}
		switch rec.Header().Get("X-Instance") {
		case "A":
			vioA = true
		case "B":
			vioB = true
		}
	}

	if !vioA || !vioB {
		t.Fatalf("esperaba alternancia entre A y B tras recuperación (vioA=%v, vioB=%v)", vioA, vioB)
	}
	if fc := gw.usuarios.FailCount(srvA.URL); fc != 0 {
		t.Fatalf("esperaba failCount=0 en A tras reset, obtuve %d", fc)
	}
}

func TestWsSinUpstreamsYHealthDelGateway(t *testing.T) {
	gw, err := NuevoGateway(Config{
		Instancia: "gateway-1",
		Usuarios:  []string{"http://ms-usuarios:8081", "http://ms-usuarios-2:8081"},
		Salas:     "http://ms-salas:8082",
		Historial: "http://ms-historial:8083",
		Chat:      nil,
	})
	if err != nil {
		t.Fatalf("error creando gateway: %v", err)
	}

	// /ws sin chat-servers -> 502 {"error":"chat_no_disponible"}
	recWS := httptest.NewRecorder()
	gw.ServeHTTP(recWS, httptest.NewRequest(http.MethodGet, "/ws", nil))
	if recWS.Code != http.StatusBadGateway {
		t.Fatalf("esperaba 502 en /ws, obtuve %d", recWS.Code)
	}
	var bodyWS map[string]string
	if err := json.Unmarshal(recWS.Body.Bytes(), &bodyWS); err != nil {
		t.Fatalf("error decodificando /ws: %v", err)
	}
	if bodyWS["error"] != "chat_no_disponible" {
		t.Fatalf("esperaba chat_no_disponible, obtuve %v", bodyWS)
	}

	// /health devuelve configuración sin consultar upstreams
	recHealth := httptest.NewRecorder()
	gw.ServeHTTP(recHealth, httptest.NewRequest(http.MethodGet, "/health", nil))
	if recHealth.Code != http.StatusOK {
		t.Fatalf("esperaba 200 en /health, obtuve %d", recHealth.Code)
	}
	var bodyHealth map[string]any
	if err := json.Unmarshal(recHealth.Body.Bytes(), &bodyHealth); err != nil {
		t.Fatalf("error decodificando /health: %v", err)
	}
	if bodyHealth["instancia"] != "gateway-1" || bodyHealth["estado"] != "ok" {
		t.Fatalf("respuesta /health inesperada: %v", bodyHealth)
	}
}
