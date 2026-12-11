package repositorio

import (
	"context"
	"errors"

	"unichat/ms-salas/modelo"
)

var (
	ErrSalaDuplicada          = errors.New("ya existe una sala con ese nombre")
	ErrDuplicado              = ErrSalaDuplicada
	ErrSalaNoEncontrada       = errors.New("sala no encontrada")
	ErrReferenciaNoEncontrada = errors.New("referencia no encontrada")
	ErrDatosInvalidos         = errors.New("datos inválidos para persistencia")
)

// Repositorio define las operaciones de persistencia de ms-salas.
type Repositorio interface {
	Crear(ctx context.Context, s modelo.Sala) error
	Listar(ctx context.Context) ([]modelo.Sala, error)
	BuscarPorID(ctx context.Context, id string) (modelo.Sala, error)
	Unirse(ctx context.Context, salaID, usuario string) (modelo.Sala, error)
	ActualizarNotificacion(ctx context.Context, salaID string, activa bool) (modelo.Sala, error)
}
