package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const ttlDedupWorker = 24 * time.Hour

var backoffPorDefecto = []time.Duration{
	1 * time.Second,
	2 * time.Second,
	4 * time.Second,
	8 * time.Second,
	16 * time.Second,
}

// DedupStore abstrae la idempotencia del worker en Redis (SET worker:dedup:{eventId} 1 NX EX 86400).
type DedupStore interface {
	Existe(ctx context.Context, clave string) (bool, error)
	Adquirir(ctx context.Context, clave string, ttl time.Duration) (bool, error)
	Liberar(ctx context.Context, clave string) error
}

// RedisDedup implementa DedupStore sobre Redis.
type RedisDedup struct {
	client *redis.Client
}

// NuevoRedisDedup crea el cliente Redis del worker.
func NuevoRedisDedup(redisURL string) (*RedisDedup, error) {
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("REDIS_URL inválida %q: %w", redisURL, err)
	}
	return &RedisDedup{client: redis.NewClient(opts)}, nil
}

func (r *RedisDedup) Existe(ctx context.Context, clave string) (bool, error) {
	n, err := r.client.Exists(ctx, clave).Result()
	return n > 0, err
}

func (r *RedisDedup) Adquirir(ctx context.Context, clave string, ttl time.Duration) (bool, error) {
	return r.client.SetNX(ctx, clave, "1", ttl).Result()
}

func (r *RedisDedup) Liberar(ctx context.Context, clave string) error {
	return r.client.Del(ctx, clave).Err()
}

func (r *RedisDedup) Cerrar() {
	_ = r.client.Close()
}

// EventoNotificacion representa el evento consumido desde q.notificaciones.
type EventoNotificacion struct {
	EventID             string `json:"eventId"`
	Tipo                string `json:"tipo,omitempty"`
	SalaID              string `json:"salaId"`
	SalaNombre          string `json:"salaNombre,omitempty"`
	Usuario             string `json:"usuario"`
	Contenido           string `json:"contenido"`
	NotificacionActiva  bool   `json:"notificacion_activa"`
	NotificacionActivaC bool   `json:"notificacionActiva"`
	Instancia           string `json:"instancia,omitempty"`
	EnviadoEn           string `json:"enviadoEn,omitempty"`
}

// Notificar devuelve true si la sala tiene activas las notificaciones a Telegram.
func (e EventoNotificacion) Notificar() bool {
	return e.NotificacionActiva || e.NotificacionActivaC
}

type errorTemporal struct {
	err        error
	retryAfter time.Duration
}

func (e *errorTemporal) Error() string { return e.err.Error() }

// ConfigProcesador define la configuración del despachador de webhooks.
type ConfigProcesador struct {
	WebhookExternoURL string
	TelegramMock      bool
	TelegramMockURL   string
	TelegramAPIBase   string
	TelegramBotToken  string
	TelegramChatID    string
}

// Procesador despacha cada evento de q.notificaciones a Telegram y al sistema externo
// con idempotencia en Redis, backoff exponencial (1s, 2s, 4s, 8s, 16s) y soporte 429 retry_after.
type Procesador struct {
	cfg     ConfigProcesador
	dedup   DedupStore
	httpCli *http.Client
	backoff []time.Duration
	dormir  func(context.Context, time.Duration) error
}

// NuevoProcesador construye el procesador con timeout HTTP de 5s.
func NuevoProcesador(cfg ConfigProcesador, dedup DedupStore) *Procesador {
	if cfg.TelegramAPIBase == "" {
		cfg.TelegramAPIBase = "https://api.telegram.org"
	}
	return &Procesador{
		cfg:   cfg,
		dedup: dedup,
		httpCli: &http.Client{
			Timeout: 5 * time.Second,
		},
		backoff: backoffPorDefecto,
		dormir: func(ctx context.Context, d time.Duration) error {
			t := time.NewTimer(d)
			defer t.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-t.C:
				return nil
			}
		},
	}
}

// Procesar ejecuta la entrega idempotente y con reintentos de un mensaje AMQP.
// Retorna true si debe hacerse ACK, o false si debe hacerse NACK sin requeue (envío a chat.dlx -> q.dlq).
func (p *Procesador) Procesar(ctx context.Context, rawBody []byte) bool {
	var ev EventoNotificacion
	if err := json.Unmarshal(rawBody, &ev); err != nil {
		slog.Error("process", "eventId", "desconocido", "evento", "dlq", "razon", "json_invalido", "err", err)
		return false
	}
	ev.EventID = strings.TrimSpace(ev.EventID)
	if ev.EventID == "" {
		slog.Error("process", "eventId", "", "evento", "dlq", "razon", "event_id_vacio")
		return false
	}

	claveDedup := "worker:dedup:" + ev.EventID
	if p.dedup != nil {
		existe, err := p.dedup.Existe(ctx, claveDedup)
		if err != nil {
			slog.Warn("error consultando dedup en Redis, continuando entrega", "eventId", ev.EventID, "err", err)
		} else if existe {
			slog.Info("process", "eventId", ev.EventID, "evento", "ok", "duplicado", true)
			return true
		}
	}

	externoOK := strings.TrimSpace(p.cfg.WebhookExternoURL) == ""
	telegramOK := !ev.Notificar()

	maxReintentos := len(p.backoff)
	for intento := 0; intento <= maxReintentos; intento++ {
		var errEntrega error
		var retryAfter time.Duration

		if !externoOK {
			if err := p.enviarWebhookExterno(ctx, ev.EventID, rawBody); err != nil {
				errEntrega = err
				var te *errorTemporal
				if errors.As(err, &te) && te.retryAfter > retryAfter {
					retryAfter = te.retryAfter
				}
			} else {
				externoOK = true
			}
		}

		if errEntrega == nil && !telegramOK {
			if err := p.enviarTelegram(ctx, ev); err != nil {
				errEntrega = err
				var te *errorTemporal
				if errors.As(err, &te) && te.retryAfter > retryAfter {
					retryAfter = te.retryAfter
				}
			} else {
				telegramOK = true
			}
		}

		if errEntrega == nil {
			if p.dedup != nil {
				if _, err := p.dedup.Adquirir(ctx, claveDedup, ttlDedupWorker); err != nil {
					slog.Warn("error registrando dedup post-entrega en Redis", "eventId", ev.EventID, "err", err)
				}
			}
			slog.Info("process", "eventId", ev.EventID, "evento", "ok")
			return true
		}

		if ctx.Err() != nil {
			slog.Warn("process", "eventId", ev.EventID, "evento", "requeue", "razon", "contexto_cancelado", "err", ctx.Err())
			return false
		}

		if intento == maxReintentos {
			slog.Error("process", "eventId", ev.EventID, "evento", "dlq", "err", errEntrega)
			return false
		}

		espera := p.backoff[intento]
		if retryAfter > 0 {
			espera = retryAfter
		}
		slog.Warn("process",
			"eventId", ev.EventID,
			"evento", fmt.Sprintf("reintento_%d", intento+1),
			"espera", espera.String(),
			"err", errEntrega,
		)
		if err := p.dormir(ctx, espera); err != nil {
			slog.Warn("process", "eventId", ev.EventID, "evento", "requeue", "razon", "contexto_cancelado", "err", err)
			return false
		}
	}

	return false
}

func (p *Procesador) enviarWebhookExterno(ctx context.Context, eventID string, rawBody []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.cfg.WebhookExternoURL, bytes.NewReader(rawBody))
	if err != nil {
		return fmt.Errorf("request webhook externo: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Event-Id", eventID)

	resp, err := p.httpCli.Do(req)
	if err != nil {
		return &errorTemporal{err: fmt.Errorf("webhook externo: %w", err)}
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.StatusCode >= 200 && resp.StatusCode < 500 {
		// 2xx o 4xx (no 5xx) se considera completado y no reintenta.
		return nil
	}
	return &errorTemporal{err: fmt.Errorf("webhook externo devolvió HTTP %d", resp.StatusCode)}
}

func (p *Procesador) enviarTelegram(ctx context.Context, ev EventoNotificacion) error {
	endpoint := ""
	chatID := p.cfg.TelegramChatID
	if p.cfg.TelegramMock {
		endpoint = p.cfg.TelegramMockURL
		if chatID == "" {
			chatID = "mock-grupo"
		}
	} else {
		if strings.TrimSpace(p.cfg.TelegramBotToken) == "" || strings.TrimSpace(p.cfg.TelegramChatID) == "" {
			slog.Warn("TELEGRAM_BOT_TOKEN o TELEGRAM_CHAT_ID vacíos; omitiendo envío real a Telegram", "eventId", ev.EventID)
			return nil
		}
		endpoint = strings.TrimRight(p.cfg.TelegramAPIBase, "/") + "/bot" + p.cfg.TelegramBotToken + "/sendMessage"
	}

	texto := fmt.Sprintf("%s: %s", ev.Usuario, ev.Contenido)
	cuerpo, err := json.Marshal(map[string]string{
		"chat_id": chatID,
		"text":    texto,
	})
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(cuerpo))
	if err != nil {
		return fmt.Errorf("request telegram: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := p.httpCli.Do(req)
	if err != nil {
		return &errorTemporal{err: fmt.Errorf("telegram: %w", err)}
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))

	if resp.StatusCode == http.StatusTooManyRequests {
		var body429 struct {
			Parameters struct {
				RetryAfter int `json:"retry_after"`
			} `json:"parameters"`
		}
		_ = json.Unmarshal(data, &body429)
		espera := time.Duration(body429.Parameters.RetryAfter) * time.Second
		if espera <= 0 {
			espera = 1 * time.Second
		}
		return &errorTemporal{
			err:        fmt.Errorf("telegram 429 rate limit (retry_after=%v)", espera),
			retryAfter: espera,
		}
	}

	if resp.StatusCode >= 500 {
		return &errorTemporal{err: fmt.Errorf("telegram devolvió HTTP %d", resp.StatusCode)}
	}
	// 2xx o 4xx distinto de 429 -> éxito/no reintentar.
	return nil
}
