package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type mockDedup struct {
	mu     sync.Mutex
	claves map[string]struct{}
}

func (m *mockDedup) RegistrarSiNuevo(_ context.Context, clave string, _ time.Duration) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.claves[clave]; ok {
		return false, nil
	}
	m.claves[clave] = struct{}{}
	return true, nil
}

func TestWebhookIdempotenciaMismoEventId(t *testing.T) {
	dedup := &mockDedup{claves: make(map[string]struct{})}
	srv := NuevoServidorExterno("sistema-externo-1", dedup)
	mux := http.NewServeMux()
	srv.Registrar(mux)

	payload := `{"eventId":"evt-123","salaId":"sala-1","usuario":"alice","contenido":"hola"}`

	// Primer POST -> 201 {"ok":true}
	rec1 := httptest.NewRecorder()
	mux.ServeHTTP(rec1, httptest.NewRequest(http.MethodPost, "/webhook", bytes.NewBufferString(payload)))
	if rec1.Code != http.StatusCreated {
		t.Fatalf("primer POST: esperaba 201, obtuve %d: %s", rec1.Code, rec1.Body.String())
	}

	// Segundo POST con el mismo eventId -> 200 {"duplicado":true} sin guardar
	rec2 := httptest.NewRecorder()
	mux.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/webhook", bytes.NewBufferString(payload)))
	if rec2.Code != http.StatusOK {
		t.Fatalf("segundo POST: esperaba 200, obtuve %d: %s", rec2.Code, rec2.Body.String())
	}
	var resp2 map[string]any
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatalf("JSON inválido en segundo POST: %v", err)
	}
	if resp2["duplicado"] != true {
		t.Fatalf("esperaba duplicado=true, obtuve %v", resp2)
	}

	// Verificar que solo hay 1 evento guardado en GET /eventos
	recList := httptest.NewRecorder()
	mux.ServeHTTP(recList, httptest.NewRequest(http.MethodGet, "/eventos", nil))
	var lista map[string]any
	if err := json.Unmarshal(recList.Body.Bytes(), &lista); err != nil {
		t.Fatalf("JSON inválido en /eventos: %v", err)
	}
	if int(lista["total"].(float64)) != 1 {
		t.Fatalf("esperaba total=1 evento guardado, obtuve %v", lista["total"])
	}
}
