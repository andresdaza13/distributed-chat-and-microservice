package main

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"

	"unichat/shared/web"
)

const HeaderRequestID = "X-Request-Id"

// Config agrupa los upstreams y la identidad del API Gateway.
type Config struct {
	Instancia string
	Usuarios  []string
	Salas     string
	Historial string
	Chat      []string
}

// Gateway enruta tráfico HTTP por prefijo y balancea réplicas con round-robin,
// circuit breaker pasivo por upstream y reintento acotado (1 reintento en otro upstream sano).
type Gateway struct {
	instancia  string
	usuarios   *Balanceador
	salas      *url.URL
	historial  *url.URL
	chat       *Balanceador
	transporte *http.Transport
}

// NuevoGateway construye el gateway validando los upstreams configurados.
func NuevoGateway(cfg Config) (*Gateway, error) {
	balUsuarios, err := NuevoBalanceador(cfg.Usuarios)
	if err != nil {
		return nil, fmt.Errorf("USUARIOS_UPSTREAMS: %w", err)
	}
	balChat, err := NuevoBalanceador(cfg.Chat)
	if err != nil {
		return nil, fmt.Errorf("CHAT_UPSTREAMS: %w", err)
	}
	salasURL, err := parsearUpstreamOpcional(cfg.Salas)
	if err != nil {
		return nil, fmt.Errorf("SALAS_UPSTREAM: %w", err)
	}
	historialURL, err := parsearUpstreamOpcional(cfg.Historial)
	if err != nil {
		return nil, fmt.Errorf("HISTORIAL_UPSTREAM: %w", err)
	}

	return &Gateway{
		instancia: cfg.Instancia,
		usuarios:  balUsuarios,
		salas:     salasURL,
		historial: historialURL,
		chat:      balChat,
		transporte: &http.Transport{
			DialContext: (&net.Dialer{
				Timeout:   1500 * time.Millisecond,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ForceAttemptHTTP2:     false,
			MaxIdleConns:          200,
			MaxIdleConnsPerHost:   50,
			IdleConnTimeout:       60 * time.Second,
			ResponseHeaderTimeout: 5 * time.Second,
		},
	}, nil
}

func parsearUpstreamOpcional(raw string) (*url.URL, error) {
	limpio := strings.TrimSpace(raw)
	if limpio == "" {
		return nil, nil
	}
	u, err := url.Parse(limpio)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("upstream inválido %q", raw)
	}
	return u, nil
}

// ServeHTTP implementa el enrutamiento por prefijo del API Gateway.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	reqID := strings.TrimSpace(r.Header.Get(HeaderRequestID))
	if reqID == "" {
		reqID = uuid.NewString()
		r.Header.Set(HeaderRequestID, reqID)
	}
	w.Header().Set(HeaderRequestID, reqID)
	w.Header().Set(web.HeaderGateway, g.instancia)

	path := r.URL.Path

	if path == "/health" && r.Method == http.MethodGet {
		g.responderSalud(w)
		return
	}

	switch {
	case coincidePrefijo(path, "/api/usuarios"):
		g.reenviarConBalanceo(w, r, g.usuarios, "usuarios_no_disponible", reqID)

	case coincidePrefijo(path, "/api/salas"):
		if g.salas == nil {
			web.JSON(w, http.StatusBadGateway, map[string]string{
				"error":     "salas_no_disponible",
				"instancia": g.instancia,
			})
			return
		}
		g.reenviarUnico(w, r, g.salas, reqID)

	case coincidePrefijo(path, "/api/historial"):
		if g.historial == nil {
			web.JSON(w, http.StatusBadGateway, map[string]string{
				"error":     "historial_no_disponible",
				"instancia": g.instancia,
			})
			return
		}
		g.reenviarUnico(w, r, g.historial, reqID)

	case coincidePrefijo(path, "/api/presencia"):
		g.reenviarConBalanceo(w, r, g.chat, "chat_no_disponible", reqID)

	case coincidePrefijo(path, "/ws"):
		g.reenviarWebSocket(w, r, reqID)

	default:
		web.Error(w, http.StatusNotFound, "ruta_no_encontrada", "ruta no definida en el api-gateway", g.instancia)
	}
}

// reenviarConBalanceo aplica round-robin con circuit breaker pasivo y hasta 1 reintento
// contra otro upstream sano si ocurre un error de red o timeout.
//
// Nota de diseño (sustentación): reintentar POST en UniChat es seguro porque la base de datos
// tiene un índice UNIQUE case-insensitive sobre nombre_normalizado; si el primer intento llegó
// a persistir antes de perder conexión, el reintento devuelve 409 Conflict, que es una respuesta
// válida del servicio (no un error).
func (g *Gateway) reenviarConBalanceo(w http.ResponseWriter, r *http.Request, bal *Balanceador, codigoSinConfig, reqID string) {
	if len(bal.URLs()) == 0 {
		web.JSON(w, http.StatusBadGateway, map[string]string{
			"error":     codigoSinConfig,
			"instancia": g.instancia,
		})
		return
	}

	var cuerpo []byte
	if r.Body != nil {
		var err error
		cuerpo, err = io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			web.Error(w, http.StatusBadRequest, "lectura_cuerpo", "no se pudo leer el cuerpo de la petición", g.instancia)
			return
		}
		r.Body.Close()
	}

	excluidos := make(map[string]bool, 2)
	var ultimoUpstream string

	for intento := 1; intento <= 2; intento++ {
		cand, _, todosEnCooldown := bal.Siguiente(excluidos)
		if cand == nil {
			if intento == 1 && todosEnCooldown {
				web.JSON(w, http.StatusServiceUnavailable, map[string]string{
					"error": "sin_upstreams_disponibles",
				})
				return
			}
			// No quedan otros upstreams sanos para reintentar tras un fallo en el intento 1.
			if todosEnCooldown {
				web.JSON(w, http.StatusServiceUnavailable, map[string]string{
					"error": "sin_upstreams_disponibles",
				})
				return
			}
			g.responder502(w, ultimoUpstream)
			return
		}

		destinoStr := cand.url.String()
		ultimoUpstream = destinoStr
		excluidos[destinoStr] = true

		rec, errRed := g.ejecutarProxy(r, cuerpo, cand.url, reqID)
		if errRed != nil {
			bal.RegistrarFallo(cand)
			slog.Info("routing",
				"path", r.URL.Path,
				"target", destinoStr,
				"intento", intento,
				"resultado", "fallo",
				"request_id", reqID,
			)
			// Si fue el intento 1, el bucle intentará UNA vez más contra otro upstream sano.
			if intento == 1 {
				continue
			}
			g.responder502(w, destinoStr)
			return
		}

		// Respuesta HTTP recibida del upstream: 5xx cuenta como fallo del breaker; 2xx/3xx/4xx cuentan como éxito.
		if rec.status >= 500 {
			bal.RegistrarFallo(cand)
			slog.Info("routing",
				"path", r.URL.Path,
				"target", destinoStr,
				"intento", intento,
				"resultado", "fallo",
				"status", rec.status,
				"request_id", reqID,
			)
		} else {
			bal.RegistrarExito(cand)
			slog.Info("routing",
				"path", r.URL.Path,
				"target", destinoStr,
				"intento", intento,
				"resultado", "ok",
				"status", rec.status,
				"request_id", reqID,
			)
		}

		rec.escribirEn(w)
		return
	}
}

func (g *Gateway) reenviarUnico(w http.ResponseWriter, r *http.Request, destino *url.URL, reqID string) {
	var cuerpo []byte
	if r.Body != nil {
		var err error
		cuerpo, err = io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			web.Error(w, http.StatusBadRequest, "lectura_cuerpo", "no se pudo leer el cuerpo de la petición", g.instancia)
			return
		}
		r.Body.Close()
	}

	rec, errRed := g.ejecutarProxy(r, cuerpo, destino, reqID)
	if errRed != nil {
		slog.Info("routing",
			"path", r.URL.Path,
			"target", destino.String(),
			"intento", 1,
			"resultado", "fallo",
			"request_id", reqID,
		)
		g.responder502(w, destino.String())
		return
	}

	resultado := "ok"
	if rec.status >= 500 {
		resultado = "fallo"
	}
	slog.Info("routing",
		"path", r.URL.Path,
		"target", destino.String(),
		"intento", 1,
		"resultado", resultado,
		"status", rec.status,
		"request_id", reqID,
	)
	rec.escribirEn(w)
}

func (g *Gateway) ejecutarProxy(orig *http.Request, cuerpo []byte, destino *url.URL, reqID string) (*capturadorRespuesta, error) {
	target := *destino
	req := orig.Clone(orig.Context())
	if cuerpo != nil {
		req.Body = io.NopCloser(bytes.NewReader(cuerpo))
		req.ContentLength = int64(len(cuerpo))
	}

	var errRed error
	rec := nuevoCapturador()

	proxy := &httputil.ReverseProxy{
		Transport: g.transporte,
		Director: func(out *http.Request) {
			out.URL.Scheme = target.Scheme
			out.URL.Host = target.Host
			out.Host = target.Host
			// Path y RawQuery se preservan intactos (sin StripPrefix).
			out.Header.Set(web.HeaderGateway, g.instancia)
			out.Header.Set(HeaderRequestID, reqID)
		},
		ErrorHandler: func(_ http.ResponseWriter, _ *http.Request, err error) {
			errRed = err
			slog.Error("error reenviando a upstream",
				"path", orig.URL.Path,
				"upstream", target.String(),
				"request_id", reqID,
				"err", err,
			)
		},
	}

	proxy.ServeHTTP(rec, req)
	if errRed != nil {
		return nil, errRed
	}
	return rec, nil
}

// reenviarWebSocket aplica round-robin atómico SOLO en el upgrade HTTP inicial y entrega
// el ResponseWriter directo a httputil.ReverseProxy para que Go 1.23+ gestione el túnel
// WebSocket bidireccional (101 Switching Protocols) sin buffering.
//
// Decisión de diseño: el circuit breaker pasivo y los reintentos NO aplican a /ws porque
// reintentar un upgrade WebSocket es ambiguo (el cliente pudo haber iniciado handshake/estado).
// Si el chat-server elegido cae, el upgrade falla una sola vez con 502 y el cliente reconecta.
func (g *Gateway) reenviarWebSocket(w http.ResponseWriter, r *http.Request, reqID string) {
	destino, seq := g.chat.SiguienteSimple()
	if destino == nil {
		slog.Info("routing", "path", r.URL.Path, "target", "none", "intento", 1, "resultado", "fallo", "request_id", reqID)
		web.JSON(w, http.StatusBadGateway, map[string]string{
			"error": "chat_no_disponible",
		})
		return
	}

	target := *destino
	destinoStr := target.String()
	slog.Info("routing",
		"path", r.URL.Path,
		"target", destinoStr,
		"intento", 1,
		"resultado", "upgrade",
		"contador", seq,
		"request_id", reqID,
	)

	proxy := &httputil.ReverseProxy{
		Transport: g.transporte,
		Director: func(out *http.Request) {
			out.URL.Scheme = target.Scheme
			out.URL.Host = target.Host
			out.Host = target.Host
			// Path (/ws) y query (?usuario=...&sala=...) se preservan intactos.
			out.Header.Set(web.HeaderGateway, g.instancia)
			out.Header.Set(HeaderRequestID, reqID)
		},
		ErrorHandler: func(rw http.ResponseWriter, req *http.Request, err error) {
			slog.Error("error en upgrade WebSocket hacia chat-server",
				"path", req.URL.Path,
				"upstream", destinoStr,
				"request_id", reqID,
				"err", err,
			)
			g.responder502(rw, destinoStr)
		},
	}

	proxy.ServeHTTP(w, r)
}

func (g *Gateway) responder502(w http.ResponseWriter, upstream string) {
	web.JSON(w, http.StatusBadGateway, map[string]string{
		"error":     "upstream_no_disponible",
		"mensaje":   "el servicio destino no respondió",
		"upstream":  upstream,
		"instancia": g.instancia,
	})
}

func (g *Gateway) responderSalud(w http.ResponseWriter) {
	salas := ""
	if g.salas != nil {
		salas = g.salas.String()
	}
	historial := ""
	if g.historial != nil {
		historial = g.historial.String()
	}
	web.JSON(w, http.StatusOK, map[string]any{
		"instancia": g.instancia,
		"estado":    "ok",
		"upstreams": map[string]any{
			"usuarios":  g.usuarios.URLs(),
			"salas":     salas,
			"historial": historial,
			"chat":      g.chat.URLs(),
		},
	})
}

func coincidePrefijo(path, prefijo string) bool {
	return path == prefijo || strings.HasPrefix(path, prefijo+"/")
}

// capturadorRespuesta almacena la respuesta del upstream en memoria para permitir
// reintento limpio si falla la conexión y evaluar el código HTTP para el circuit breaker.
type capturadorRespuesta struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func nuevoCapturador() *capturadorRespuesta {
	return &capturadorRespuesta{
		header: make(http.Header),
		status: http.StatusOK,
	}
}

func (c *capturadorRespuesta) Header() http.Header {
	return c.header
}

func (c *capturadorRespuesta) WriteHeader(code int) {
	c.status = code
}

func (c *capturadorRespuesta) Write(p []byte) (int, error) {
	return c.body.Write(p)
}

func (c *capturadorRespuesta) escribirEn(w http.ResponseWriter) {
	for k, vals := range c.header {
		if strings.EqualFold(k, HeaderRequestID) || strings.EqualFold(k, web.HeaderGateway) {
			continue
		}
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(c.status)
	_, _ = w.Write(c.body.Bytes())
}
