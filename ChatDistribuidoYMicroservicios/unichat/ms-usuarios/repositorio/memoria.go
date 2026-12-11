package repositorio

import (
	"context"
	"sort"
	"strings"
	"sync"

	"unichat/ms-usuarios/modelo"
)

// MemoriaRepositorio implementa Repositorio en RAM para pruebas unitarias rápidas.
type MemoriaRepositorio struct {
	mu       sync.RWMutex
	usuarios map[string]modelo.Usuario
}

// NuevoMemoria crea un repositorio en memoria vacío.
func NuevoMemoria() *MemoriaRepositorio {
	return &MemoriaRepositorio{usuarios: make(map[string]modelo.Usuario)}
}

func (r *MemoriaRepositorio) Crear(_ context.Context, u modelo.Usuario) error {
	clave := strings.ToLower(u.Nombre)
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, existe := r.usuarios[clave]; existe {
		return ErrUsuarioDuplicado
	}
	r.usuarios[clave] = u
	return nil
}

func (r *MemoriaRepositorio) BuscarPorNombre(_ context.Context, nombre string) (modelo.Usuario, error) {
	clave := strings.ToLower(nombre)
	r.mu.RLock()
	defer r.mu.RUnlock()
	u, ok := r.usuarios[clave]
	if !ok {
		return modelo.Usuario{}, ErrUsuarioNoEncontrado
	}
	return u, nil
}

func (r *MemoriaRepositorio) Listar(_ context.Context) ([]modelo.Usuario, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	lista := make([]modelo.Usuario, 0, len(r.usuarios))
	for _, u := range r.usuarios {
		lista = append(lista, u)
	}
	sort.Slice(lista, func(i, j int) bool {
		return lista[i].CreadoEn.Before(lista[j].CreadoEn)
	})
	return lista, nil
}
