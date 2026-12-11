package repositorio

import (
	"context"
	"sort"
	"strings"
	"sync"

	"unichat/ms-salas/modelo"
)

// MemoriaRepositorio implementa Repositorio en RAM para pruebas unitarias rápidas.
type MemoriaRepositorio struct {
	mu      sync.RWMutex
	salas   map[string]modelo.Sala
	nombres map[string]string
}

// NuevoMemoria crea un repositorio en memoria vacío.
func NuevoMemoria() *MemoriaRepositorio {
	return &MemoriaRepositorio{
		salas:   make(map[string]modelo.Sala),
		nombres: make(map[string]string),
	}
}

func (r *MemoriaRepositorio) Crear(_ context.Context, s modelo.Sala) error {
	clave := strings.ToLower(s.Nombre)
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, existe := r.nombres[clave]; existe {
		return ErrSalaDuplicada
	}
	copia := clonarSala(s)
	r.salas[s.ID] = copia
	r.nombres[clave] = s.ID
	return nil
}

func (r *MemoriaRepositorio) Listar(_ context.Context) ([]modelo.Sala, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	lista := make([]modelo.Sala, 0, len(r.salas))
	for _, s := range r.salas {
		lista = append(lista, clonarSala(s))
	}
	sort.Slice(lista, func(i, j int) bool {
		return lista[i].CreadaEn.Before(lista[j].CreadaEn)
	})
	return lista, nil
}

func (r *MemoriaRepositorio) BuscarPorID(_ context.Context, id string) (modelo.Sala, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	s, ok := r.salas[id]
	if !ok {
		return modelo.Sala{}, ErrSalaNoEncontrada
	}
	return clonarSala(s), nil
}

func (r *MemoriaRepositorio) Unirse(_ context.Context, salaID, usuario string) (modelo.Sala, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.salas[salaID]
	if !ok {
		return modelo.Sala{}, ErrSalaNoEncontrada
	}
	for _, m := range s.Miembros {
		if strings.EqualFold(m, usuario) {
			return clonarSala(s), nil
		}
	}
	s.Miembros = append(s.Miembros, usuario)
	r.salas[salaID] = s
	return clonarSala(s), nil
}

func (r *MemoriaRepositorio) ActualizarNotificacion(_ context.Context, salaID string, activa bool) (modelo.Sala, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.salas[salaID]
	if !ok {
		return modelo.Sala{}, ErrSalaNoEncontrada
	}
	s.NotificacionActiva = activa
	r.salas[salaID] = s
	return clonarSala(s), nil
}

func clonarSala(s modelo.Sala) modelo.Sala {
	copia := s
	copia.Miembros = append([]string(nil), s.Miembros...)
	return copia
}
