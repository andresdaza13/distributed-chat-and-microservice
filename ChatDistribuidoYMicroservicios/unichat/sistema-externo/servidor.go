package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"unichat/shared/web"
)

const ttlDedupExterno = 24 * time.Hour

// DedupStore abstrae el registro idempotente por eventId en Redis (SET externo:evento:{eventId} 1 NX EX 86400).
type DedupStore interface {
	RegistrarSiNuevo(ctx context.Context, clave string, ttl time.Duration) (bool, error)
}

// RedisDedup implementa DedupStore sobre Redis.
type RedisDedup struct {
	client *redis.Client
}

// NuevoRedisDedup crea el cliente Redis de deduplicación.
func NuevoRedisDedup(redisURL string) (*RedisDedup, error) {
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("REDIS_URL inválida %q: %w", redisURL, err)
	}
	return &RedisDedup{client: redis.NewClient(opts)}, nil
}

func (r *RedisDedup) RegistrarSiNuevo(ctx context.Context, clave string, ttl time.Duration) (bool, error) {
	return r.client.SetNX(ctx, clave, "1", ttl).Result()
}

func (r *RedisDedup) Cerrar() {
	_ = r.client.Close()
}

// EventoWebhook es el payload recibido en POST /webhook.
type EventoWebhook struct {
	EventID            string `json:"eventId"`
	Tipo               string `json:"tipo,omitempty"`
	SalaID             string `json:"salaId"`
	SalaNombre         string `json:"salaNombre,omitempty"`
	Usuario            string `json:"usuario"`
	Contenido          string `json:"contenido"`
	NotificacionActiva bool   `json:"notificacion_activa,omitempty"`
	Instancia          string `json:"instancia,omitempty"`
	EnviadoEn          string `json:"enviadoEn,omitempty"`
	RecibidoEn         string `json:"recibidoEn,omitempty"`
}

// MensajeTelegramMock representa un envío simulado en POST /webhook/telegram cuando TELEGRAM_MOCK=true.
type MensajeTelegramMock struct {
	MessageID  int64  `json:"message_id"`
	ChatID     string `json:"chat_id"`
	Text       string `json:"text"`
	RecibidoEn string `json:"recibidoEn"`
}

// ServidorExterno expone /webhook, /webhook/telegram, /eventos y /health.
type ServidorExterno struct {
	instancia string
	dedup     DedupStore

	mu          sync.RWMutex
	eventos     []EventoWebhook
	telegramMsg []MensajeTelegramMock
}

// NuevoServidorExterno crea el servidor HTTP del sistema externo.
func NuevoServidorExterno(instancia string, dedup DedupStore) *ServidorExterno {
	return &ServidorExterno{
		instancia: instancia,
		dedup:     dedup,
	}
}

// Registrar asocia las rutas HTTP al ServeMux.
func (s *ServidorExterno) Registrar(mux *http.ServeMux) {
	mux.HandleFunc("GET /health", s.salud)
	mux.HandleFunc("POST /webhook", s.recibirWebhook)
	mux.HandleFunc("POST /webhook/telegram", s.recibirTelegramMock)
	mux.HandleFunc("GET /eventos", s.listarEventos)
}

func (s *ServidorExterno) salud(w http.ResponseWriter, _ *http.Request) {
	s.mu.RLock()
	total := len(s.eventos)
	tgTotal := len(s.telegramMsg)
	s.mu.RUnlock()

	web.JSON(w, http.StatusOK, map[string]any{
		"estado":               "ok",
		"instancia":            s.instancia,
		"eventosGuardados":     total,
		"telegramMockEnviados": tgTotal,
	})
}

func (s *ServidorExterno) recibirWebhook(w http.ResponseWriter, r *http.Request) {
	var ev EventoWebhook
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20))
	if err := dec.Decode(&ev); err != nil {
		web.Error(w, http.StatusBadRequest, "json_invalido", err.Error(), s.instancia)
		return
	}
	ev.EventID = strings.TrimSpace(ev.EventID)
	if ev.EventID == "" {
		web.Error(w, http.StatusBadRequest, "event_id_requerido", "el campo eventId es obligatorio", s.instancia)
		return
	}

	clave := "externo:evento:" + ev.EventID
	nuevo, err := s.dedup.RegistrarSiNuevo(r.Context(), clave, ttlDedupExterno)
	if err != nil {
		slog.Error("error verificando idempotencia en Redis", "eventId", ev.EventID, "err", err)
		web.Error(w, http.StatusInternalServerError, "error_redis", "no se pudo verificar idempotencia", s.instancia)
		return
	}
	if !nuevo {
		slog.Info("webhook duplicado descartado", "eventId", ev.EventID, "instancia", s.instancia)
		web.JSON(w, http.StatusOK, map[string]any{
			"duplicado": true,
			"eventId":   ev.EventID,
		})
		return
	}

	ev.RecibidoEn = time.Now().UTC().Format(time.RFC3339Nano)
	s.mu.Lock()
	s.eventos = append(s.eventos, ev)
	total := len(s.eventos)
	s.mu.Unlock()

	slog.Info("webhook evento guardado", "eventId", ev.EventID, "usuario", ev.Usuario, "total", total, "instancia", s.instancia)
	web.JSON(w, http.StatusCreated, map[string]any{
		"ok":      true,
		"eventId": ev.EventID,
	})
}

func (s *ServidorExterno) recibirTelegramMock(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ChatID string `json:"chat_id"`
		Text   string `json:"text"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20))
	if err := dec.Decode(&req); err != nil {
		web.Error(w, http.StatusBadRequest, "json_invalido", err.Error(), s.instancia)
		return
	}

	s.mu.Lock()
	msgID := int64(len(s.telegramMsg) + 1)
	s.telegramMsg = append(s.telegramMsg, MensajeTelegramMock{
		MessageID:  msgID,
		ChatID:     req.ChatID,
		Text:       req.Text,
		RecibidoEn: time.Now().UTC().Format(time.RFC3339Nano),
	})
	s.mu.Unlock()

	slog.Info("telegram mock enviado", "message_id", msgID, "chat_id", req.ChatID, "text", req.Text)
	web.JSON(w, http.StatusOK, map[string]any{
		"ok": true,
		"result": map[string]any{
			"message_id": msgID,
		},
	})
}

func (s *ServidorExterno) listarEventos(w http.ResponseWriter, r *http.Request) {
	page := 0
	size := 100
	if p := r.URL.Query().Get("page"); p != "" {
		if v, err := strconv.Atoi(p); err == nil && v >= 0 {
			page = v
		}
	}
	if sz := r.URL.Query().Get("size"); sz != "" {
		if v, err := strconv.Atoi(sz); err == nil && v > 0 && v <= 100 {
			size = v
		}
	}

	s.mu.RLock()
	total := len(s.eventos)
	copia := append([]EventoWebhook(nil), s.eventos...)
	tgCopia := append([]MensajeTelegramMock(nil), s.telegramMsg...)
	s.mu.RUnlock()

	// Devolver los más recientes primero o últimos 100 paginados.
	inicio := total - (page+1)*size
	fin := total - page*size
	if fin < 0 {
		fin = 0
	}
	if inicio < 0 {
		inicio = 0
	}
	pagina := []EventoWebhook{}
	if inicio < fin {
		pagina = copia[inicio:fin]
	}

	web.JSON(w, http.StatusOK, map[string]any{
		"page":              page,
		"size":              size,
		"total":             total,
		"eventos":           pagina,
		"telegramMockTotal": len(tgCopia),
		"telegramMock":      tgCopia,
	})
}
