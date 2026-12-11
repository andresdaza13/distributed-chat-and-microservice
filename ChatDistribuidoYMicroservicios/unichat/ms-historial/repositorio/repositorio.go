package repositorio

import (
	"context"
	"errors"

	"unichat/ms-historial/modelo"
)

var (
	ErrDuplicado              = errors.New("evento duplicado")
	ErrReferenciaNoEncontrada = errors.New("referencia no encontrada")
	ErrDatosInvalidos         = errors.New("datos inválidos para persistencia")
)

// Repositorio define las operaciones de persistencia de ms-historial.
type Repositorio interface {
	GuardarIdempotente(ctx context.Context, m modelo.Mensaje) error
	ConsultarPorSala(ctx context.Context, salaID string, page, size int) ([]modelo.Mensaje, int64, error)
}
