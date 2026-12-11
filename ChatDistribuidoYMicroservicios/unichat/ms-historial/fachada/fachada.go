package fachada

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"

	"unichat/ms-historial/dto"
	"unichat/ms-historial/modelo"
	"unichat/ms-historial/repositorio"
)

var (
	ErrEventoInvalido     = errors.New("evento de chat inválido")
	ErrPaginacionInvalida = errors.New("parámetros de paginación inválidos")
)

// Fachada encapsula la lógica de persistencia idempotente y consulta paginada.
type Fachada struct {
	repo repositorio.Repositorio
}

// Nueva crea una fachada con el repositorio indicado.
func Nueva(repo repositorio.Repositorio) *Fachada {
	return &Fachada{repo: repo}
}

func (f *Fachada) RegistrarEvento(ctx context.Context, ev dto.EventoChatDTO) error {
	if _, err := uuid.Parse(ev.EventID); err != nil {
		return ErrEventoInvalido
	}
	if _, err := uuid.Parse(ev.SalaID); err != nil {
		return ErrEventoInvalido
	}
	if strings.TrimSpace(ev.Usuario) == "" || strings.TrimSpace(ev.Contenido) == "" {
		return ErrEventoInvalido
	}

	enviadoEn := time.Now().UTC()
	if ev.EnviadoEn != "" {
		parsed, err := time.Parse(time.RFC3339Nano, ev.EnviadoEn)
		if err != nil {
			return ErrEventoInvalido
		}
		enviadoEn = parsed.UTC()
	}

	instancia := strings.TrimSpace(ev.Instancia)
	if instancia == "" {
		instancia = "desconocida"
	}

	return f.repo.GuardarIdempotente(ctx, modelo.Mensaje{
		EventID:   strings.ToLower(ev.EventID),
		SalaID:    strings.ToLower(ev.SalaID),
		Usuario:   strings.TrimSpace(ev.Usuario),
		Contenido: ev.Contenido,
		Instancia: instancia,
		EnviadoEn: enviadoEn,
	})
}

func (f *Fachada) Consultar(ctx context.Context, salaID string, page, size int) (dto.PaginaHistorialDTO, error) {
	if _, err := uuid.Parse(salaID); err != nil {
		return dto.PaginaHistorialDTO{}, ErrPaginacionInvalida
	}
	if page < 0 || size <= 0 || size > 100 {
		return dto.PaginaHistorialDTO{}, ErrPaginacionInvalida
	}

	mensajes, total, err := f.repo.ConsultarPorSala(ctx, strings.ToLower(salaID), page, size)
	if err != nil {
		return dto.PaginaHistorialDTO{}, err
	}

	dtos := make([]dto.MensajeDTO, 0, len(mensajes))
	for _, m := range mensajes {
		dtos = append(dtos, dto.MensajeDTO{
			ID:        m.EventID,
			SalaID:    m.SalaID,
			Usuario:   m.Usuario,
			Contenido: m.Contenido,
			Instancia: m.Instancia,
			EnviadoEn: m.EnviadoEn.UTC().Format(time.RFC3339Nano),
		})
	}

	totalPaginas := int((total + int64(size) - 1) / int64(size))
	return dto.PaginaHistorialDTO{
		SalaID:         strings.ToLower(salaID),
		Page:           page,
		Size:           size,
		TotalElementos: total,
		TotalPaginas:   totalPaginas,
		Mensajes:       dtos,
	}, nil
}
