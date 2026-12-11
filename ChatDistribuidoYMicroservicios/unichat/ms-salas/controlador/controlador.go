package controlador

import (
	"errors"
	"log/slog"
	"net/http"

	"unichat/ms-salas/dto"
	"unichat/ms-salas/fachada"
	"unichat/ms-salas/repositorio"
	"unichat/shared/web"
)

// Controlador expone los endpoints HTTP de ms-salas.
type Controlador struct {
	fachada   *fachada.Fachada
	instancia string
}

// Nuevo crea un controlador HTTP para ms-salas.
func Nuevo(f *fachada.Fachada, instancia string) *Controlador {
	return &Controlador{fachada: f, instancia: instancia}
}

// Registrar asocia las rutas de ms-salas al ServeMux.
func (c *Controlador) Registrar(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/salas/health", c.salud)
	mux.HandleFunc("POST /api/salas", c.crear)
	mux.HandleFunc("GET /api/salas", c.listar)
	mux.HandleFunc("GET /api/salas/{id}", c.obtener)
	mux.HandleFunc("POST /api/salas/{id}/unirse", c.unirse)
	mux.HandleFunc("PATCH /api/salas/{id}/notificaciones", c.actualizarNotificacion)
}

func (c *Controlador) salud(w http.ResponseWriter, _ *http.Request) {
	web.JSON(w, http.StatusOK, map[string]string{
		"estado":    "ok",
		"servicio":  "ms-salas",
		"instancia": c.instancia,
	})
}

func (c *Controlador) crear(w http.ResponseWriter, r *http.Request) {
	var req dto.CrearSalaRequest
	if err := web.LeerJSON(r, &req); err != nil {
		web.Error(w, http.StatusBadRequest, "json_invalido", err.Error(), c.instancia)
		return
	}
	s, err := c.fachada.Crear(r.Context(), req)
	if err != nil {
		c.responderError(w, r, err, "no se pudo crear la sala")
		return
	}
	web.JSON(w, http.StatusCreated, s)
}

func (c *Controlador) listar(w http.ResponseWriter, r *http.Request) {
	salas, err := c.fachada.Listar(r.Context())
	if err != nil {
		slog.Error("error interno HTTP", "metodo", r.Method, "ruta", r.URL.Path, "instancia", c.instancia, "err", err)
		web.Error(w, http.StatusInternalServerError, "error_interno", "no se pudieron listar las salas", c.instancia)
		return
	}
	web.JSON(w, http.StatusOK, salas)
}

func (c *Controlador) obtener(w http.ResponseWriter, r *http.Request) {
	s, err := c.fachada.BuscarPorID(r.Context(), r.PathValue("id"))
	if err != nil {
		c.responderError(w, r, err, "no se pudo consultar la sala")
		return
	}
	web.JSON(w, http.StatusOK, s)
}

func (c *Controlador) unirse(w http.ResponseWriter, r *http.Request) {
	var req dto.UnirseSalaRequest
	if err := web.LeerJSON(r, &req); err != nil {
		web.Error(w, http.StatusBadRequest, "json_invalido", err.Error(), c.instancia)
		return
	}
	s, err := c.fachada.Unirse(r.Context(), r.PathValue("id"), req.Usuario)
	if err != nil {
		c.responderError(w, r, err, "no se pudo unir a la sala")
		return
	}
	web.JSON(w, http.StatusOK, s)
}

func (c *Controlador) actualizarNotificacion(w http.ResponseWriter, r *http.Request) {
	var req dto.ActualizarNotificacionRequest
	if err := web.LeerJSON(r, &req); err != nil {
		web.Error(w, http.StatusBadRequest, "json_invalido", err.Error(), c.instancia)
		return
	}
	s, err := c.fachada.ActualizarNotificacion(r.Context(), r.PathValue("id"), req.NotificacionActiva)
	if err != nil {
		c.responderError(w, r, err, "no se pudo actualizar la notificación")
		return
	}
	web.JSON(w, http.StatusOK, s)
}

func (c *Controlador) responderError(w http.ResponseWriter, r *http.Request, err error, defecto string) {
	switch {
	case errors.Is(err, fachada.ErrNombreSalaInvalido), errors.Is(err, fachada.ErrUsuarioInvalido), errors.Is(err, repositorio.ErrDatosInvalidos):
		web.Error(w, http.StatusBadRequest, "datos_invalidos", err.Error(), c.instancia)
	case errors.Is(err, repositorio.ErrDuplicado):
		web.Error(w, http.StatusConflict, "conflicto", err.Error(), c.instancia)
	case errors.Is(err, repositorio.ErrSalaNoEncontrada), errors.Is(err, repositorio.ErrReferenciaNoEncontrada):
		web.Error(w, http.StatusNotFound, "sala_no_encontrada", err.Error(), c.instancia)
	default:
		slog.Error("error interno HTTP", "metodo", r.Method, "ruta", r.URL.Path, "instancia", c.instancia, "err", err)
		web.Error(w, http.StatusInternalServerError, "error_interno", defecto, c.instancia)
	}
}
