package fachada

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"unichat/ms-usuarios/dto"
	"unichat/ms-usuarios/modelo"
	"unichat/ms-usuarios/repositorio"
)

var ErrNombreInvalido = errors.New("el nombre de usuario debe tener entre 1 y 30 caracteres")

// Fachada encapsula la lógica de negocio de ms-usuarios.
type Fachada struct {
	repo      repositorio.Repositorio
	instancia string
}

// Nueva crea una fachada con el repositorio e ID de réplica indicados.
func Nueva(repo repositorio.Repositorio, instancia string) *Fachada {
	return &Fachada{repo: repo, instancia: instancia}
}

func (f *Fachada) Registrar(ctx context.Context, nombre string) (dto.UsuarioDTO, error) {
	limpio := strings.TrimSpace(nombre)
	n := utf8.RuneCountInString(limpio)
	if n == 0 || n > 30 {
		return dto.UsuarioDTO{}, ErrNombreInvalido
	}

	u := modelo.Usuario{
		ID:       uuid.NewString(),
		Nombre:   limpio,
		CreadoEn: time.Now().UTC(),
	}
	if err := f.repo.Crear(ctx, u); err != nil {
		return dto.UsuarioDTO{}, err
	}
	return f.aDTO(u), nil
}

func (f *Fachada) Consultar(ctx context.Context, nombre string) (dto.UsuarioDTO, error) {
	limpio := strings.TrimSpace(nombre)
	if limpio == "" {
		return dto.UsuarioDTO{}, ErrNombreInvalido
	}
	u, err := f.repo.BuscarPorNombre(ctx, limpio)
	if err != nil {
		return dto.UsuarioDTO{}, err
	}
	return f.aDTO(u), nil
}

func (f *Fachada) Listar(ctx context.Context) (dto.ListaUsuariosDTO, error) {
	usuarios, err := f.repo.Listar(ctx)
	if err != nil {
		return dto.ListaUsuariosDTO{}, err
	}
	res := make([]dto.UsuarioDTO, 0, len(usuarios))
	for _, u := range usuarios {
		res = append(res, f.aDTO(u))
	}
	return dto.ListaUsuariosDTO{Instancia: f.instancia, Usuarios: res}, nil
}

func (f *Fachada) aDTO(u modelo.Usuario) dto.UsuarioDTO {
	return dto.UsuarioDTO{
		ID:        u.ID,
		Nombre:    u.Nombre,
		CreadoEn:  u.CreadoEn.UTC().Format(time.RFC3339Nano),
		Instancia: f.instancia,
	}
}
