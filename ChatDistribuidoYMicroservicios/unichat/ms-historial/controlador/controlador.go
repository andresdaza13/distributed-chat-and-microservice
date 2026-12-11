package controlador

import (
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"unichat/ms-historial/fachada"
	"unichat/ms-historial/mensajeria"
	"unichat/ms-historial/repositorio"
	"unichat/shared/web"
)

// Controlador expone los endpoints HTTP de ms-historial.
type Controlador struct {
	fachada    *fachada.Fachada
	consumidor *mensajeria.Consumidor
	instancia  string
}

// Nuevo crea un controlador HTTP para ms-historial.
func Nuevo(f *fachada.Fachada, c *mensajeria.Consumidor, instancia string) *Controlador {
	return &Controlador{fachada: f, consumidor: c, instancia: instancia}
}

// Registrar asocia las rutas de ms-historial al ServeMux.
func (c *Controlador) Registrar(mux *http.ServeMux) {
	mux.HandleFunc("GET /health", c.salud)
	mux.HandleFunc("GET /api/historial/health", c.salud)
	mux.HandleFunc("GET /api/historial/{salaId}", c.consultar)
}

func (c *Controlador) salud(w http.ResponseWriter, _ *http.Request) {
	estadoRabbit := mensajeria.EstadoCaido
	if c.consumidor != nil {
		estadoRabbit = c.consumidor.Estado()
	}
	web.JSON(w, http.StatusOK, map[string]string{
		"estado":    "ok",
		"servicio":  "ms-historial",
		"instancia": c.instancia,
		"rabbitmq":  string(estadoRabbit),
	})
}

func (c *Controlador) consultar(w http.ResponseWriter, r *http.Request) {
	salaID := r.PathValue("salaId")
	page := 0
	size := 50

	if p := r.URL.Query().Get("page"); p != "" {
		v, err := strconv.Atoi(p)
		if err != nil {
			web.Error(w, http.StatusBadRequest, "paginacion_invalida", "parámetro page inválido", c.instancia)
			return
		}
		page = v
	}
	if s := r.URL.Query().Get("size"); s != "" {
		v, err := strconv.Atoi(s)
		if err != nil {
			web.Error(w, http.StatusBadRequest, "paginacion_invalida", "parámetro size inválido", c.instancia)
			return
		}
		size = v
	}

	res, err := c.fachada.Consultar(r.Context(), salaID, page, size)
	if err != nil {
		switch {
		case errors.Is(err, fachada.ErrPaginacionInvalida), errors.Is(err, repositorio.ErrDatosInvalidos):
			web.Error(w, http.StatusBadRequest, "parametros_invalidos", err.Error(), c.instancia)
		default:
			slog.Error("error interno HTTP", "metodo", r.Method, "ruta", r.URL.Path, "instancia", c.instancia, "err", err)
			web.Error(w, http.StatusInternalServerError, "error_interno", "no se pudo consultar el historial", c.instancia)
		}
		return
	}
	web.JSON(w, http.StatusOK, res)
}
