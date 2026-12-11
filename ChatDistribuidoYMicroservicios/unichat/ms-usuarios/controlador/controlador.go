package controlador

import (
	"errors"
	"log/slog"
	"net/http"

	"unichat/ms-usuarios/dto"
	"unichat/ms-usuarios/fachada"
	"unichat/ms-usuarios/repositorio"
	"unichat/shared/web"
)

// Controlador expone los endpoints HTTP de ms-usuarios.
type Controlador struct {
	fachada   *fachada.Fachada
	instancia string
}

// Nuevo crea un controlador HTTP para ms-usuarios.
func Nuevo(f *fachada.Fachada, instancia string) *Controlador {
	return &Controlador{fachada: f, instancia: instancia}
}

// Registrar asocia las rutas de ms-usuarios al ServeMux.
func (c *Controlador) Registrar(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/usuarios/health", c.salud)
	mux.HandleFunc("POST /api/usuarios", c.registrar)
	mux.HandleFunc("GET /api/usuarios", c.listar)
	mux.HandleFunc("GET /api/usuarios/{nombre}", c.consultar)
}

func (c *Controlador) salud(w http.ResponseWriter, _ *http.Request) {
	web.JSON(w, http.StatusOK, map[string]string{
		"estado":    "ok",
		"servicio":  "ms-usuarios",
		"replica":   c.instancia,
		"instancia": c.instancia,
	})
}

func (c *Controlador) registrar(w http.ResponseWriter, r *http.Request) {
	var req dto.RegistrarUsuarioRequest
	if err := web.LeerJSON(r, &req); err != nil {
		web.Error(w, http.StatusBadRequest, "json_invalido", err.Error(), c.instancia)
		return
	}
	u, err := c.fachada.Registrar(r.Context(), req.Nombre)
	if err != nil {
		switch {
		case errors.Is(err, fachada.ErrNombreInvalido), errors.Is(err, repositorio.ErrDatosInvalidos):
			web.Error(w, http.StatusBadRequest, "nombre_invalido", err.Error(), c.instancia)
		case errors.Is(err, repositorio.ErrDuplicado):
			web.Error(w, http.StatusConflict, "conflicto", err.Error(), c.instancia)
		case errors.Is(err, repositorio.ErrReferenciaNoEncontrada):
			web.Error(w, http.StatusNotFound, "referencia_no_encontrada", err.Error(), c.instancia)
		default:
			slog.Error("error interno HTTP", "metodo", r.Method, "ruta", r.URL.Path, "instancia", c.instancia, "err", err)
			web.Error(w, http.StatusInternalServerError, "error_interno", "no se pudo registrar el usuario", c.instancia)
		}
		return
	}
	web.JSON(w, http.StatusCreated, u)
}

func (c *Controlador) consultar(w http.ResponseWriter, r *http.Request) {
	nombre := r.PathValue("nombre")
	u, err := c.fachada.Consultar(r.Context(), nombre)
	if err != nil {
		switch {
		case errors.Is(err, fachada.ErrNombreInvalido), errors.Is(err, repositorio.ErrDatosInvalidos):
			web.Error(w, http.StatusBadRequest, "nombre_invalido", err.Error(), c.instancia)
		case errors.Is(err, repositorio.ErrUsuarioNoEncontrado):
			web.Error(w, http.StatusNotFound, "usuario_no_encontrado", err.Error(), c.instancia)
		default:
			slog.Error("error interno HTTP", "metodo", r.Method, "ruta", r.URL.Path, "instancia", c.instancia, "err", err)
			web.Error(w, http.StatusInternalServerError, "error_interno", "no se pudo consultar el usuario", c.instancia)
		}
		return
	}
	web.JSON(w, http.StatusOK, u)
}

func (c *Controlador) listar(w http.ResponseWriter, r *http.Request) {
	res, err := c.fachada.Listar(r.Context())
	if err != nil {
		slog.Error("error interno HTTP", "metodo", r.Method, "ruta", r.URL.Path, "instancia", c.instancia, "err", err)
		web.Error(w, http.StatusInternalServerError, "error_interno", "no se pudieron listar los usuarios", c.instancia)
		return
	}
	web.JSON(w, http.StatusOK, res)
}
