package fachada

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"unichat/ms-salas/dto"
	"unichat/ms-salas/modelo"
	"unichat/ms-salas/repositorio"
)

var (
	ErrNombreSalaInvalido = errors.New("el nombre de la sala debe tener entre 1 y 60 caracteres")
	ErrUsuarioInvalido    = errors.New("el nombre de usuario es obligatorio")
)

// Fachada encapsula la lógica de negocio de ms-salas.
type Fachada struct {
	repo repositorio.Repositorio
}

// Nueva crea una fachada con el repositorio indicado.
func Nueva(repo repositorio.Repositorio) *Fachada {
	return &Fachada{repo: repo}
}

func (f *Fachada) Crear(ctx context.Context, req dto.CrearSalaRequest) (dto.SalaDTO, error) {
	nombre := strings.TrimSpace(req.Nombre)
	n := utf8.RuneCountInString(nombre)
	if n == 0 || n > 60 {
		return dto.SalaDTO{}, ErrNombreSalaInvalido
	}
	creadaPor := strings.TrimSpace(req.CreadaPor)
	if creadaPor == "" {
		return dto.SalaDTO{}, ErrUsuarioInvalido
	}

	s := modelo.Sala{
		ID:                 uuid.NewString(),
		Nombre:             nombre,
		CreadaPor:          creadaPor,
		NotificacionActiva: req.NotificacionActiva,
		Miembros:           []string{creadaPor},
		CreadaEn:           time.Now().UTC(),
	}
	if err := f.repo.Crear(ctx, s); err != nil {
		return dto.SalaDTO{}, err
	}
	return aDTO(s), nil
}

func (f *Fachada) Listar(ctx context.Context) ([]dto.SalaDTO, error) {
	salas, err := f.repo.Listar(ctx)
	if err != nil {
		return nil, err
	}
	res := make([]dto.SalaDTO, 0, len(salas))
	for _, s := range salas {
		res = append(res, aDTO(s))
	}
	return res, nil
}

func (f *Fachada) BuscarPorID(ctx context.Context, id string) (dto.SalaDTO, error) {
	s, err := f.repo.BuscarPorID(ctx, id)
	if err != nil {
		return dto.SalaDTO{}, err
	}
	return aDTO(s), nil
}

func (f *Fachada) Unirse(ctx context.Context, salaID, usuario string) (dto.SalaDTO, error) {
	limpio := strings.TrimSpace(usuario)
	if limpio == "" {
		return dto.SalaDTO{}, ErrUsuarioInvalido
	}
	s, err := f.repo.Unirse(ctx, salaID, limpio)
	if err != nil {
		return dto.SalaDTO{}, err
	}
	return aDTO(s), nil
}

func (f *Fachada) ActualizarNotificacion(ctx context.Context, salaID string, activa bool) (dto.SalaDTO, error) {
	s, err := f.repo.ActualizarNotificacion(ctx, salaID, activa)
	if err != nil {
		return dto.SalaDTO{}, err
	}
	return aDTO(s), nil
}

func aDTO(s modelo.Sala) dto.SalaDTO {
	miembros := s.Miembros
	if miembros == nil {
		miembros = []string{}
	}
	return dto.SalaDTO{
		ID:                 s.ID,
		Nombre:             s.Nombre,
		CreadaPor:          s.CreadaPor,
		NotificacionActiva: s.NotificacionActiva,
		Miembros:           miembros,
		CreadaEn:           s.CreadaEn.UTC().Format(time.RFC3339Nano),
	}
}
