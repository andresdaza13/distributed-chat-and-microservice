package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"

	"unichat/shared/web"
)

const (
	writeWait  = 10 * time.Second
	pongWait   = 60 * time.Second
	pingPeriod = 25 * time.Second
)

// ServidorChat expone GET /ws, GET /health y GET /api/presencia/{salaId}.
type ServidorChat struct {
	instancia string
	hub       *Hub
	broker    PubSubBroker
	rabbit    PublicadorEventos
	upgrader  websocket.Upgrader
}

// NuevoServidorChat construye los handlers HTTP/WebSocket de chat-server.
func NuevoServidorChat(instancia string, hub *Hub, broker PubSubBroker, rabbit PublicadorEventos) *ServidorChat {
	return &ServidorChat{
		instancia: instancia,
		hub:       hub,
		broker:    broker,
		rabbit:    rabbit,
		upgrader: websocket.Upgrader{
			ReadBufferSize:  1024,
			WriteBufferSize: 1024,
			CheckOrigin: func(_ *http.Request) bool {
				return true
			},
		},
	}
}

// Registrar monta las rutas de chat-server sobre el ServeMux.
func (s *ServidorChat) Registrar(mux *http.ServeMux) {
	mux.HandleFunc("GET /health", s.salud)
	mux.HandleFunc("GET /ws", s.manejarWS)
	mux.HandleFunc("GET /api/presencia/{salaId}", s.consultarPresencia)
}

func (s *ServidorChat) salud(w http.ResponseWriter, _ *http.Request) {
	estadoRedis := EstadoReconectando
	if s.broker != nil {
		estadoRedis = s.broker.Estado()
	}
	estadoRabbit := EstadoCaido
	if s.rabbit != nil {
		estadoRabbit = s.rabbit.Estado()
	}
	web.JSON(w, http.StatusOK, map[string]string{
		"estado":    "ok",
		"instancia": s.instancia,
		"redis":     estadoRedis,
		"rabbitmq":  estadoRabbit,
	})
}

func (s *ServidorChat) consultarPresencia(w http.ResponseWriter, r *http.Request) {
	salaID := r.PathValue("salaId")
	todos, err := s.broker.ScanPresencia(r.Context(), salaID)
	if err != nil {
		slog.Error("error consultando presencia con SCAN", "sala", salaID, "instancia", s.instancia, "err", err)
		web.Error(w, http.StatusInternalServerError, "error_presencia", "no se pudo consultar presencia en Redis", s.instancia)
		return
	}

	enInstancia := make([]PresenciaItem, 0)
	for _, p := range todos {
		if p.Instancia == s.instancia {
			enInstancia = append(enInstancia, p)
		}
	}
	if todos == nil {
		todos = []PresenciaItem{}
	}

	web.JSON(w, http.StatusOK, map[string]any{
		"salaId":          salaID,
		"instancia":       s.instancia,
		"enEstaInstancia": enInstancia,
		"usuariosEnLinea": todos,
	})
}

func (s *ServidorChat) manejarWS(w http.ResponseWriter, r *http.Request) {
	usuario := strings.TrimSpace(r.URL.Query().Get("usuario"))
	sala := strings.TrimSpace(r.URL.Query().Get("sala"))
	if usuario == "" || sala == "" {
		web.Error(w, http.StatusBadRequest, "handshake_invalido",
			"los parámetros query 'usuario' y 'sala' son obligatorios", s.instancia)
		return
	}

	if _, err := uuid.Parse(sala); err == nil {
		// Precargar configuración autoritativa de la sala (caché 30s, timeout 2s, fail-safe false).
		_ = s.hub.ConsultarSala(r.Context(), sala)
	}

	respHeaders := http.Header{}
	respHeaders.Set(web.HeaderInstancia, s.instancia)

	conn, err := s.upgrader.Upgrade(w, r, respHeaders)
	if err != nil {
		slog.Warn("falló upgrade WebSocket", "usuario", usuario, "sala", sala, "instancia", s.instancia, "err", err)
		return
	}

	cliente := NuevoCliente(usuario, sala)
	if err := s.hub.Registrar(context.Background(), cliente); err != nil {
		slog.Error("error registrando cliente en sala", "usuario", usuario, "sala", sala, "instancia", s.instancia, "err", err)
		_ = conn.WriteMessage(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseInternalServerErr, "error suscribiendo a Redis"))
		_ = conn.Close()
		return
	}

	slog.Info("cliente conectado", "usuario", usuario, "sala", sala, "instancia", s.instancia)

	done := make(chan struct{})
	go s.bombaEscritura(conn, cliente, done)
	cierreLimpio := s.bombaLectura(conn, cliente)

	close(done)
	if err := s.hub.Desregistrar(context.Background(), cliente, cierreLimpio); err != nil {
		slog.Warn("error desregistrando cliente", "usuario", usuario, "sala", sala, "instancia", s.instancia, "err", err)
	}
	slog.Info("cliente desconectado", "usuario", usuario, "sala", sala, "limpio", cierreLimpio, "instancia", s.instancia)
}

func (s *ServidorChat) bombaLectura(conn *websocket.Conn, cliente *Cliente) bool {
	defer conn.Close()
	conn.SetReadLimit(64 * 1024)
	_ = conn.SetReadDeadline(time.Now().Add(pongWait))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(pongWait))
	})

	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				return true
			}
			slog.Debug("cierre abrupto WebSocket", "usuario", cliente.Usuario, "sala", cliente.SalaID, "err", err)
			return false
		}

		var entrante MensajeEntrante
		if err := json.Unmarshal(data, &entrante); err != nil {
			slog.Warn("mensaje JSON inválido recibido por WebSocket",
				"usuario", cliente.Usuario, "sala", cliente.SalaID, "err", err)
			continue
		}

		switch strings.ToLower(strings.TrimSpace(entrante.Tipo)) {
		case "heartbeat":
			if err := s.hub.Heartbeat(context.Background(), cliente); err != nil {
				slog.Error("error procesando heartbeat", "usuario", cliente.Usuario, "instancia", s.instancia, "err", err)
			}
		case "typing":
			if _, err := s.hub.RegistrarTyping(context.Background(), cliente); err != nil {
				slog.Error("error procesando typing", "usuario", cliente.Usuario, "sala", cliente.SalaID, "instancia", s.instancia, "err", err)
			}
		case "", "mensaje":
			if _, err := s.hub.PublicarMensaje(context.Background(), cliente, entrante); err != nil {
				slog.Error("error publicando mensaje",
					"usuario", cliente.Usuario, "sala", cliente.SalaID, "instancia", s.instancia, "err", err)
			}
		default:
			slog.Warn("tipo de evento WebSocket desconocido", "tipo", entrante.Tipo, "usuario", cliente.Usuario)
		}
	}
}

func (s *ServidorChat) bombaEscritura(conn *websocket.Conn, cliente *Cliente, done <-chan struct{}) {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		_ = conn.Close()
	}()

	for {
		select {
		case <-done:
			return
		case payload := <-cliente.Enviar:
			_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
				return
			}
		case <-ticker.C:
			_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}
