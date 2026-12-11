package fachada_test

import (
	"context"
	"testing"

	"unichat/ms-salas/dto"
	"unichat/ms-salas/fachada"
	"unichat/ms-salas/repositorio"
)

func TestUnirseIdempotenteYListadoDeSalas(t *testing.T) {
	repo := repositorio.NuevoMemoria()
	fach := fachada.Nueva(repo)
	ctx := context.Background()

	creada, err := fach.Crear(ctx, dto.CrearSalaRequest{
		Nombre:             "Sistemas Distribuidos",
		CreadaPor:          "ana",
		NotificacionActiva: true,
	})
	if err != nil {
		t.Fatalf("error creando sala: %v", err)
	}
	if !creada.NotificacionActiva {
		t.Fatalf("esperaba notificacion_activa=true")
	}

	// Primera unión de carlos -> miembro nuevo
	despues1, err := fach.Unirse(ctx, creada.ID, "carlos")
	if err != nil {
		t.Fatalf("error uniendo a carlos: %v", err)
	}
	if len(despues1.Miembros) != 2 {
		t.Fatalf("esperaba 2 miembros, obtuve %v", despues1.Miembros)
	}

	// Segunda unión de carlos (con mayúsculas y espacios) -> idempotente, no duplica
	despues2, err := fach.Unirse(ctx, creada.ID, "  Carlos ")
	if err != nil {
		t.Fatalf("error en unión idempotente: %v", err)
	}
	if len(despues2.Miembros) != 2 {
		t.Fatalf("esperaba seguir con 2 miembros, obtuve %v", despues2.Miembros)
	}

	// Listar todas las salas devuelve la sala creada
	salas, err := fach.Listar(ctx)
	if err != nil {
		t.Fatalf("error listando salas: %v", err)
	}
	if len(salas) != 1 || salas[0].ID != creada.ID {
		t.Fatalf("listado inesperado: %+v", salas)
	}
}
