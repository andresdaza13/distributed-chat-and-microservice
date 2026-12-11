package fachada_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"unichat/ms-historial/dto"
	"unichat/ms-historial/fachada"
	"unichat/ms-historial/repositorio"
)

func TestPaginacionHistorialEIdempotencia(t *testing.T) {
	repo := repositorio.NuevoMemoria()
	fach := fachada.Nueva(repo)
	ctx := context.Background()

	salaID := uuid.NewString()
	base := time.Date(2026, 12, 3, 18, 0, 0, 0, time.UTC)

	var primerEventID string
	for i := 1; i <= 55; i++ {
		evID := uuid.NewString()
		if i == 1 {
			primerEventID = evID
		}
		err := fach.RegistrarEvento(ctx, dto.EventoChatDTO{
			EventID:   evID,
			Tipo:      "MENSAJE_CREADO",
			SalaID:    salaID,
			Usuario:   "ana",
			Contenido: fmt.Sprintf("mensaje %02d", i),
			Instancia: "chat-server-1",
			EnviadoEn: base.Add(time.Duration(i) * time.Second).Format(time.RFC3339Nano),
		})
		if err != nil {
			t.Fatalf("error registrando evento %d: %v", i, err)
		}
	}

	// Reenvío duplicado del primer evento -> idempotente (total sigue en 55)
	if err := fach.RegistrarEvento(ctx, dto.EventoChatDTO{
		EventID:   primerEventID,
		Tipo:      "MENSAJE_CREADO",
		SalaID:    salaID,
		Usuario:   "ana",
		Contenido: "mensaje 01",
		Instancia: "chat-server-1",
		EnviadoEn: base.Add(time.Second).Format(time.RFC3339Nano),
	}); err != nil {
		t.Fatalf("error en idempotencia: %v", err)
	}

	// Página 0 con size=50 -> últimos 50 mensajes (del 06 al 55 en orden cronológico)
	p0, err := fach.Consultar(ctx, salaID, 0, 50)
	if err != nil {
		t.Fatalf("error consultando página 0: %v", err)
	}
	if p0.TotalElementos != 55 || p0.TotalPaginas != 2 {
		t.Fatalf("totales inesperados: elementos=%d paginas=%d", p0.TotalElementos, p0.TotalPaginas)
	}
	if len(p0.Mensajes) != 50 {
		t.Fatalf("esperaba 50 mensajes en página 0, obtuve %d", len(p0.Mensajes))
	}
	if p0.Mensajes[0].Contenido != "mensaje 06" || p0.Mensajes[49].Contenido != "mensaje 55" {
		t.Fatalf("orden o rango inesperado en página 0: primero=%q ultimo=%q",
			p0.Mensajes[0].Contenido, p0.Mensajes[49].Contenido)
	}

	// Página 1 con size=50 -> 5 mensajes más antiguos (del 01 al 05)
	p1, err := fach.Consultar(ctx, salaID, 1, 50)
	if err != nil {
		t.Fatalf("error consultando página 1: %v", err)
	}
	if len(p1.Mensajes) != 5 {
		t.Fatalf("esperaba 5 mensajes en página 1, obtuve %d", len(p1.Mensajes))
	}
	if p1.Mensajes[0].Contenido != "mensaje 01" || p1.Mensajes[4].Contenido != "mensaje 05" {
		t.Fatalf("orden inesperado en página 1: primero=%q ultimo=%q",
			p1.Mensajes[0].Contenido, p1.Mensajes[4].Contenido)
	}
}
