package fachada_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"unichat/ms-usuarios/controlador"
	"unichat/ms-usuarios/fachada"
	"unichat/ms-usuarios/repositorio"
	"unichat/shared/web"
)

func TestRegistrarUsuarioDuplicadoResponde409(t *testing.T) {
	repo := repositorio.NuevoMemoria()
	fach := fachada.Nueva(repo, "replica-1")
	ctrl := controlador.Nuevo(fach, "replica-1")
	inst := web.NuevaInstancia("ms-usuarios")
	inst.ID = "replica-1"

	mux := http.NewServeMux()
	ctrl.Registrar(mux)
	handler := inst.Middleware(mux)

	// Primer registro -> 201 Created
	body1 := bytes.NewBufferString(`{"nombre":"Ana"}`)
	req1 := httptest.NewRequest(http.MethodPost, "/api/usuarios", body1)
	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, req1)

	if rec1.Code != http.StatusCreated {
		t.Fatalf("esperaba 201, obtuve %d: %s", rec1.Code, rec1.Body.String())
	}
	if rec1.Header().Get("X-Instance") != "replica-1" {
		t.Fatalf("esperaba X-Instance=replica-1, obtuve %q", rec1.Header().Get("X-Instance"))
	}

	// Segundo registro con diferente capitalización -> 409 Conflict
	body2 := bytes.NewBufferString(`{"nombre":"  ana "}`)
	req2 := httptest.NewRequest(http.MethodPost, "/api/usuarios", body2)
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req2)

	if rec2.Code != http.StatusConflict {
		t.Fatalf("esperaba 409 Conflict, obtuve %d: %s", rec2.Code, rec2.Body.String())
	}

	var errDTO web.ErrorDTO
	if err := json.Unmarshal(rec2.Body.Bytes(), &errDTO); err != nil {
		t.Fatalf("error decodificando respuesta de error: %v", err)
	}
	if errDTO.Error != "conflicto" {
		t.Fatalf("esperaba código conflicto, obtuve %q", errDTO.Error)
	}
}

func TestFachadaConsultaYValidacion(t *testing.T) {
	repo := repositorio.NuevoMemoria()
	fach := fachada.Nueva(repo, "replica-2")
	ctx := context.Background()

	if _, err := fach.Registrar(ctx, "   "); !errors.Is(err, fachada.ErrNombreInvalido) {
		t.Fatalf("esperaba ErrNombreInvalido, obtuve %v", err)
	}

	creado, err := fach.Registrar(ctx, "carlos")
	if err != nil {
		t.Fatalf("error inesperado registrando: %v", err)
	}
	if creado.Instancia != "replica-2" {
		t.Fatalf("esperaba instancia replica-2, obtuve %q", creado.Instancia)
	}

	encontrado, err := fach.Consultar(ctx, "CARLOS")
	if err != nil {
		t.Fatalf("error consultando: %v", err)
	}
	if encontrado.ID != creado.ID {
		t.Fatalf("IDs no coinciden: %s vs %s", encontrado.ID, creado.ID)
	}
}
