package repositorio

import (
	"context"
	"sort"
	"sync"

	"unichat/ms-historial/modelo"
)

// MemoriaRepositorio implementa Repositorio en RAM para pruebas unitarias rápidas.
type MemoriaRepositorio struct {
	mu      sync.RWMutex
	eventos map[string]struct{}
	porSala map[string][]modelo.Mensaje
}

// NuevoMemoria crea un repositorio en memoria vacío.
func NuevoMemoria() *MemoriaRepositorio {
	return &MemoriaRepositorio{
		eventos: make(map[string]struct{}),
		porSala: make(map[string][]modelo.Mensaje),
	}
}

func (r *MemoriaRepositorio) GuardarIdempotente(_ context.Context, m modelo.Mensaje) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, existe := r.eventos[m.EventID]; existe {
		return nil
	}
	r.eventos[m.EventID] = struct{}{}
	r.porSala[m.SalaID] = append(r.porSala[m.SalaID], m)
	return nil
}

func (r *MemoriaRepositorio) ConsultarPorSala(_ context.Context, salaID string, page, size int) ([]modelo.Mensaje, int64, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	todos := append([]modelo.Mensaje(nil), r.porSala[salaID]...)
	sort.Slice(todos, func(i, j int) bool {
		if todos[i].EnviadoEn.Equal(todos[j].EnviadoEn) {
			return todos[i].EventID > todos[j].EventID
		}
		return todos[i].EnviadoEn.After(todos[j].EnviadoEn)
	})

	total := int64(len(todos))
	inicio := page * size
	if inicio >= len(todos) {
		return []modelo.Mensaje{}, total, nil
	}
	fin := inicio + size
	if fin > len(todos) {
		fin = len(todos)
	}
	pagina := append([]modelo.Mensaje(nil), todos[inicio:fin]...)
	for i, j := 0, len(pagina)-1; i < j; i, j = i+1, j-1 {
		pagina[i], pagina[j] = pagina[j], pagina[i]
	}
	return pagina, total, nil
}
