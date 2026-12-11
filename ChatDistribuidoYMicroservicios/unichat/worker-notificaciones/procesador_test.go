package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type mockDedup struct {
	mu     sync.Mutex
	claves map[string]struct{}
}

func (m *mockDedup) Existe(_ context.Context, clave string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.claves[clave]
	return ok, nil
}

func (m *mockDedup) Adquirir(_ context.Context, clave string, _ time.Duration) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.claves[clave]; ok {
		return false, nil
	}
	m.claves[clave] = struct{}{}
	return true, nil
}

func (m *mockDedup) Liberar(_ context.Context, clave string) error {
	m.mu.Lock()
	delete(m.claves, clave)
	m.mu.Unlock()
	return nil
}

func TestReintentosConBackoffExponencialYAckAlCuartoIntento(t *testing.T) {
	var intentos atomic.Int32
	srvWebhook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := intentos.Add(1)
		if n <= 3 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusCreated)
	}))
	defer srvWebhook.Close()

	srvTg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srvTg.Close()

	proc := NuevoProcesador(ConfigProcesador{
		WebhookExternoURL: srvWebhook.URL,
		TelegramMock:      true,
		TelegramMockURL:   srvTg.URL,
	}, &mockDedup{claves: make(map[string]struct{})})

	var sleeps []time.Duration
	proc.dormir = func(_ context.Context, d time.Duration) error {
		sleeps = append(sleeps, d)
		return nil
	}

	raw := []byte(`{"eventId":"evt-retry-1","salaId":"s1","usuario":"alice","contenido":"hola","notificacion_activa":true}`)
	ack := proc.Procesar(context.Background(), raw)
	if !ack {
		t.Fatalf("esperaba ack=true al 4º intento")
	}
	if intentos.Load() != 4 {
		t.Fatalf("esperaba 4 intentos HTTP, obtuve %d", intentos.Load())
	}
	esperados := []time.Duration{1 * time.Second, 2 * time.Second, 4 * time.Second}
	if len(sleeps) != len(esperados) {
		t.Fatalf("esperaba 3 sleeps %v, obtuve %v", esperados, sleeps)
	}
	for i := range esperados {
		if sleeps[i] != esperados[i] {
			t.Fatalf("sleep[%d]: esperaba %v, obtuve %v", i, esperados[i], sleeps[i])
		}
	}
}

func TestAgotaCincoReintentosYEnviaADLQ(t *testing.T) {
	var intentos atomic.Int32
	srvWebhook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		intentos.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srvWebhook.Close()

	dedup := &mockDedup{claves: make(map[string]struct{})}
	proc := NuevoProcesador(ConfigProcesador{
		WebhookExternoURL: srvWebhook.URL,
	}, dedup)

	var sleeps []time.Duration
	proc.dormir = func(_ context.Context, d time.Duration) error {
		sleeps = append(sleeps, d)
		return nil
	}

	raw := []byte(`{"eventId":"evt-dlq-1","salaId":"s1","usuario":"alice","contenido":"fallo","notificacion_activa":false}`)
	ack := proc.Procesar(context.Background(), raw)
	if ack {
		t.Fatalf("esperaba ack=false (NACK sin requeue -> DLQ) tras agotar 5 reintentos")
	}
	if _, ok := dedup.claves["worker:dedup:evt-dlq-1"]; ok {
		t.Fatalf("no debía quedar clave dedup si se agotaron los reintentos")
	}
	esperados := []time.Duration{1 * time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second}
	if len(sleeps) != len(esperados) {
		t.Fatalf("esperaba 5 sleeps %v, obtuve %v", esperados, sleeps)
	}
	for i := range esperados {
		if sleeps[i] != esperados[i] {
			t.Fatalf("sleep[%d]: esperaba %v, obtuve %v", i, esperados[i], sleeps[i])
		}
	}
	if intentos.Load() != 6 {
		t.Fatalf("esperaba 1 intento inicial + 5 reintentos = 6, obtuve %d", intentos.Load())
	}
}

func TestIdempotenciaWorkerMismoEventId(t *testing.T) {
	var llamadas atomic.Int32
	srvWebhook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		llamadas.Add(1)
		w.WriteHeader(http.StatusCreated)
	}))
	defer srvWebhook.Close()

	proc := NuevoProcesador(ConfigProcesador{
		WebhookExternoURL: srvWebhook.URL,
	}, &mockDedup{claves: make(map[string]struct{})})

	raw := []byte(`{"eventId":"evt-dup-1","salaId":"s1","usuario":"alice","contenido":"hola","notificacion_activa":false}`)

	if ack1 := proc.Procesar(context.Background(), raw); !ack1 {
		t.Fatalf("primer intento debía retornar ack=true")
	}
	if ack2 := proc.Procesar(context.Background(), raw); !ack2 {
		t.Fatalf("segundo intento (duplicado) debía retornar ack=true sin reenviar")
	}
	if llamadas.Load() != 1 {
		t.Fatalf("esperaba 1 sola llamada HTTP al webhook, obtuve %d", llamadas.Load())
	}
}

func TestTelegram429RespetaRetryAfter(t *testing.T) {
	var llamadasTg atomic.Int32
	srvTg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if llamadasTg.Add(1) == 1 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":         false,
				"parameters": map[string]any{"retry_after": 7},
			})
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srvTg.Close()

	srvExt := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}))
	defer srvExt.Close()

	proc := NuevoProcesador(ConfigProcesador{
		WebhookExternoURL: srvExt.URL,
		TelegramMock:      false,
		TelegramAPIBase:   srvTg.URL,
		TelegramBotToken:  "test-token",
		TelegramChatID:    "12345",
	}, &mockDedup{claves: make(map[string]struct{})})

	var sleeps []time.Duration
	proc.dormir = func(_ context.Context, d time.Duration) error {
		sleeps = append(sleeps, d)
		return nil
	}

	raw := []byte(`{"eventId":"evt-429-1","salaId":"s1","usuario":"alice","contenido":"hola","notificacion_activa":true}`)
	if ack := proc.Procesar(context.Background(), raw); !ack {
		t.Fatalf("esperaba ack=true tras retry_after")
	}
	if len(sleeps) != 1 || sleeps[0] != 7*time.Second {
		t.Fatalf("esperaba sleep de 7s por retry_after, obtuve %v", sleeps)
	}
}

func TestWorkerMuereTrasExternoYAntesDeTelegramReprocesaSinDuplicarExterno(t *testing.T) {
	var muExt sync.Mutex
	eventosExternos := make(map[string]struct{})
	var externoGuardados atomic.Int32
	var externoLlamadas atomic.Int32

	srvExt := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		externoLlamadas.Add(1)
		var ev struct {
			EventID string `json:"eventId"`
		}
		_ = json.NewDecoder(r.Body).Decode(&ev)
		muExt.Lock()
		_, dup := eventosExternos[ev.EventID]
		if !dup {
			eventosExternos[ev.EventID] = struct{}{}
		}
		muExt.Unlock()
		if dup {
			w.WriteHeader(http.StatusOK)
			return
		}
		externoGuardados.Add(1)
		w.WriteHeader(http.StatusCreated)
	}))
	defer srvExt.Close()

	var tgLlamadas atomic.Int32
	var tgEntregados atomic.Int32
	srvTg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if tgLlamadas.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		tgEntregados.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srvTg.Close()

	dedup := &mockDedup{claves: make(map[string]struct{})}
	cfg := ConfigProcesador{
		WebhookExternoURL: srvExt.URL,
		TelegramMock:      true,
		TelegramMockURL:   srvTg.URL,
	}

	ctx1, cancelar1 := context.WithCancel(context.Background())
	proc1 := NuevoProcesador(cfg, dedup)
	proc1.dormir = func(_ context.Context, _ time.Duration) error {
		// Simula caída/cierre del worker durante el backoff antes de reintentar Telegram.
		cancelar1()
		return context.Canceled
	}

	raw := []byte(`{"eventId":"evt-crash-mid-1","salaId":"s1","usuario":"alice","contenido":"hola","notificacion_activa":true}`)
	ack1 := proc1.Procesar(ctx1, raw)
	if ack1 {
		t.Fatalf("esperaba ack1=false cuando el worker muere tras entregar externo pero antes de Telegram")
	}
	if ctx1.Err() == nil {
		t.Fatalf("esperaba ctx1 cancelado tras muerte simulada")
	}
	if _, ok := dedup.claves["worker:dedup:evt-crash-mid-1"]; ok {
		t.Fatalf("la clave dedup NO debe quedar marcada si Telegram aún no se entregó")
	}
	if externoGuardados.Load() != 1 || tgEntregados.Load() != 0 {
		t.Fatalf("estado intermedio inesperado: externoGuardados=%d tgEntregados=%d", externoGuardados.Load(), tgEntregados.Load())
	}

	// Reinicio del worker (nuevo Procesador compartiendo el mismo Redis/dedup).
	proc2 := NuevoProcesador(cfg, dedup)
	ack2 := proc2.Procesar(context.Background(), raw)
	if !ack2 {
		t.Fatalf("esperaba ack2=true tras reinicio del worker")
	}
	if tgEntregados.Load() != 1 {
		t.Fatalf("esperaba tgEntregados=1 tras reproceso, obtuve %d", tgEntregados.Load())
	}
	if externoGuardados.Load() != 1 {
		t.Fatalf("esperaba externoGuardados=1 (sin duplicar en externo), obtuve %d", externoGuardados.Load())
	}
	if externoLlamadas.Load() != 2 {
		t.Fatalf("esperaba 2 llamadas HTTP al externo (1 nuevo + 1 idempotente 200), obtuve %d", externoLlamadas.Load())
	}
	if _, ok := dedup.claves["worker:dedup:evt-crash-mid-1"]; !ok {
		t.Fatalf("la clave dedup DEBE existir después de completar ambos webhooks")
	}

	// Una tercera entrega desde RabbitMQ debe ser absorbida por la dedup del worker sin llamadas HTTP adicionales.
	if ack3 := proc2.Procesar(context.Background(), raw); !ack3 {
		t.Fatalf("esperaba ack3=true para entrega repetida ya marcada en dedup")
	}
	if externoLlamadas.Load() != 2 || tgEntregados.Load() != 1 {
		t.Fatalf("no debían ocurrir llamadas HTTP en la 3.ª entrega: ext=%d tg=%d", externoLlamadas.Load(), tgEntregados.Load())
	}
}
