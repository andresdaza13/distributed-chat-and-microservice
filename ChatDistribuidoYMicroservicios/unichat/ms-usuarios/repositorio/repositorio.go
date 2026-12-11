package repositorio

import (
	"context"
	"errors"

	"unichat/ms-usuarios/modelo"
)

var (
	ErrUsuarioDuplicado        = errors.New("el nombre de usuario ya existe")
	ErrDuplicado               = ErrUsuarioDuplicado
	ErrUsuarioNoEncontrado     = errors.New("usuario no encontrado")
	ErrReferenciaNoEncontrada  = errors.New("referencia no encontrada")
	ErrDatosInvalidos          = errors.New("datos inválidos para persistencia")
)

// Repositorio define las operaciones de persistencia de ms-usuarios.
type Repositorio interface {
	Crear(ctx context.Context, u modelo.Usuario) error
	BuscarPorNombre(ctx context.Context, nombre string) (modelo.Usuario, error)
	Listar(ctx context.Context) ([]modelo.Usuario, error)
}
