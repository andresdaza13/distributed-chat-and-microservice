package web

import (
	"net/http"
	"os"
	"sync/atomic"
	"time"
)

// Instancia agrupa la identidad y métricas básicas de una réplica de servicio.
type Instancia struct {
	ID        string
	Servicio  string
	Inicio    time.Time
	atendidas atomic.Uint64
}

// NuevaInstancia obtiene el ID desde INSTANCE_ID o, en su defecto, el hostname.
func NuevaInstancia(servicio string) *Instancia {
	id := os.Getenv("INSTANCE_ID")
	if id == "" {
		h, err := os.Hostname()
		if err != nil || h == "" {
			h = "desconocida"
		}
		id = h
	}
	return &Instancia{ID: id, Servicio: servicio, Inicio: time.Now().UTC()}
}

// Registrar agrega /health e /info al mux HTTP.
func (i *Instancia) Registrar(mux *http.ServeMux) {
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		JSON(w, http.StatusOK, map[string]string{
			"estado":    "ok",
			"servicio":  i.Servicio,
			"instancia": i.ID,
			"replica":   i.ID,
		})
	})
	mux.HandleFunc("GET /info", func(w http.ResponseWriter, r *http.Request) {
		JSON(w, http.StatusOK, map[string]any{
			"servicio":             i.Servicio,
			"instancia":            i.ID,
			"replica":              i.ID,
			"activa_desde":         i.Inicio.Format(time.RFC3339),
			"peticiones_atendidas": i.atendidas.Load(),
		})
	})
}

// Middleware añade X-Instance en cada respuesta y contabiliza peticiones (excepto /health).
func (i *Instancia) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(HeaderInstancia, i.ID)
		if r.URL.Path != "/health" {
			i.atendidas.Add(1)
		}
		next.ServeHTTP(w, r)
	})
}
