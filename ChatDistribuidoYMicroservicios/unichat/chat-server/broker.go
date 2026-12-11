package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	EstadoConectado    = "conectado"
	EstadoReconectando = "reconectando"
	EstadoCaido        = "caido"

	PatronKeyspaceExpirado = "__keyevent@0__:expired"
)

// PubSubBroker abstrae las operaciones Pub/Sub, claves TTL y SCAN de Redis para pruebas unitarias.
type PubSubBroker interface {
	Subscribe(ctx context.Context, canales ...string) error
	Unsubscribe(ctx context.Context, canales ...string) error
	Publish(ctx context.Context, canal string, payload []byte) error
	SetTTL(ctx context.Context, clave, valor string, ttl time.Duration) error
	Existe(ctx context.Context, clave string) (bool, error)
	Del(ctx context.Context, clave string) error
	AcquireDedup(ctx context.Context, clave string, ttl time.Duration) bool
	ScanPresencia(ctx context.Context, salaID string) ([]PresenciaItem, error)
	Estado() string
}

// RedisBroker gestiona Redis Pub/Sub, keyspace notifications (__keyevent@0__:expired) y claves TTL.
type RedisBroker struct {
	instancia  string
	client     *redis.Client
	onMensaje  func(canal string, payload []byte)
	onExpirado func(clave string)

	mu            sync.Mutex
	pubsub        *redis.PubSub
	suscripciones map[string]struct{}
	estado        string
}

// NuevoRedisBroker crea el broker a partir de REDIS_URL (ej. redis://redis:6379/0).
func NuevoRedisBroker(
	redisURL, instancia string,
	onMensaje func(canal string, payload []byte),
	onExpirado func(clave string),
) (*RedisBroker, error) {
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("REDIS_URL inválida %q: %w", redisURL, err)
	}
	client := redis.NewClient(opts)
	return &RedisBroker{
		instancia:     instancia,
		client:        client,
		onMensaje:     onMensaje,
		onExpirado:    onExpirado,
		suscripciones: make(map[string]struct{}),
		estado:        EstadoReconectando,
	}, nil
}

// Estado devuelve "conectado" o "reconectando".
func (r *RedisBroker) Estado() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.estado
}

func (r *RedisBroker) setEstado(e string) {
	r.mu.Lock()
	r.estado = e
	r.mu.Unlock()
}

// Iniciar mantiene el loop de conexión, PSUBSCRIBE a expiraciones y lectura Pub/Sub.
func (r *RedisBroker) Iniciar(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			r.cerrarPubSub()
			return
		}
		if err := r.ejecutarCiclo(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("desconexión de Redis Pub/Sub, reintentando en 2s", "instancia", r.instancia, "err", err)
			r.setEstado(EstadoReconectando)
		}
		select {
		case <-ctx.Done():
			r.cerrarPubSub()
			return
		case <-time.After(2 * time.Second):
		}
	}
}

func (r *RedisBroker) ejecutarCiclo(ctx context.Context) error {
	pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	err := r.client.Ping(pingCtx).Err()
	cancel()
	if err != nil {
		return err
	}

	ps := r.client.PSubscribe(ctx, PatronKeyspaceExpirado)
	if _, err := ps.Receive(ctx); err != nil {
		_ = ps.Close()
		return fmt.Errorf("PSUBSCRIBE %s: %w", PatronKeyspaceExpirado, err)
	}
	slog.Info("suscripción keyspace Redis", "accion", "PSUBSCRIBE", "patron", PatronKeyspaceExpirado, "instancia", r.instancia)

	r.mu.Lock()
	r.pubsub = ps
	canales := make([]string, 0, len(r.suscripciones))
	for c := range r.suscripciones {
		canales = append(canales, c)
	}
	r.estado = EstadoConectado
	r.mu.Unlock()

	if len(canales) > 0 {
		if err := ps.Subscribe(ctx, canales...); err != nil {
			_ = ps.Close()
			return fmt.Errorf("re-suscripción tras reconexión: %w", err)
		}
		for _, c := range canales {
			slog.Info("suscripción Redis restaurada", "accion", "SUBSCRIBE", "canal", c, "instancia", r.instancia)
		}
	}

	slog.Info("Redis Pub/Sub conectado", "instancia", r.instancia)

	ch := ps.Channel()
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			_ = ps.Close()
			return nil
		case <-ticker.C:
			pctx, pcancel := context.WithTimeout(ctx, 2*time.Second)
			perr := r.client.Ping(pctx).Err()
			pcancel()
			if perr != nil {
				_ = ps.Close()
				return perr
			}
		case msg, ok := <-ch:
			if !ok {
				return fmt.Errorf("canal Pub/Sub de Redis cerrado")
			}
			if msg.Pattern == PatronKeyspaceExpirado || msg.Channel == PatronKeyspaceExpirado {
				if r.onExpirado != nil {
					r.onExpirado(msg.Payload)
				}
				continue
			}
			if r.onMensaje != nil {
				r.onMensaje(msg.Channel, []byte(msg.Payload))
			}
		}
	}
}

func (r *RedisBroker) cerrarPubSub() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.pubsub != nil {
		_ = r.pubsub.Close()
		r.pubsub = nil
	}
}

// Subscribe suscribe esta instancia a uno o más canales de Redis.
func (r *RedisBroker) Subscribe(ctx context.Context, canales ...string) error {
	if len(canales) == 0 {
		return nil
	}
	r.mu.Lock()
	for _, c := range canales {
		r.suscripciones[c] = struct{}{}
	}
	ps := r.pubsub
	r.mu.Unlock()

	if ps == nil {
		for _, c := range canales {
			slog.Warn("suscripción Redis pendiente hasta reconexión", "accion", "SUBSCRIBE", "canal", c, "instancia", r.instancia)
		}
		return nil
	}
	if err := ps.Subscribe(ctx, canales...); err != nil {
		return fmt.Errorf("SUBSCRIBE %v: %w", canales, err)
	}
	for _, c := range canales {
		slog.Info("suscripción Redis", "accion", "SUBSCRIBE", "canal", c, "instancia", r.instancia)
	}
	return nil
}

// Unsubscribe cancela la suscripción de esta instancia a los canales indicados.
func (r *RedisBroker) Unsubscribe(ctx context.Context, canales ...string) error {
	if len(canales) == 0 {
		return nil
	}
	r.mu.Lock()
	for _, c := range canales {
		delete(r.suscripciones, c)
	}
	ps := r.pubsub
	r.mu.Unlock()

	if ps == nil {
		return nil
	}
	if err := ps.Unsubscribe(ctx, canales...); err != nil {
		return fmt.Errorf("UNSUBSCRIBE %v: %w", canales, err)
	}
	for _, c := range canales {
		slog.Info("suscripción Redis", "accion", "UNSUBSCRIBE", "canal", c, "instancia", r.instancia)
	}
	return nil
}

// Publish publica un payload JSON en el canal de Redis indicado.
func (r *RedisBroker) Publish(ctx context.Context, canal string, payload []byte) error {
	if err := r.client.Publish(ctx, canal, payload).Err(); err != nil {
		return fmt.Errorf("PUBLISH %s: %w", canal, err)
	}
	return nil
}

// SetTTL escribe una clave con tiempo de expiración (SET clave valor EX ttl).
func (r *RedisBroker) SetTTL(ctx context.Context, clave, valor string, ttl time.Duration) error {
	if err := r.client.Set(ctx, clave, valor, ttl).Err(); err != nil {
		return fmt.Errorf("SET %s EX %v: %w", clave, ttl, err)
	}
	return nil
}

// Existe consulta si una clave sigue viva en Redis antes de intentar borrarla.
func (r *RedisBroker) Existe(ctx context.Context, clave string) (bool, error) {
	_, err := r.client.Get(ctx, clave).Result()
	if err == redis.Nil {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("GET %s: %w", clave, err)
	}
	return true, nil
}

// Del elimina una clave de Redis (usado al desconectarse limpiamente un usuario).
func (r *RedisBroker) Del(ctx context.Context, clave string) error {
	if err := r.client.Del(ctx, clave).Err(); err != nil {
		return fmt.Errorf("DEL %s: %w", clave, err)
	}
	return nil
}

// AcquireDedup adquiere un candado corto SET NX EX para evitar publicaciones duplicadas
// entre múltiples instancias cuando varias reciben la misma notificación de expiración de typing:*.
func (r *RedisBroker) AcquireDedup(ctx context.Context, clave string, ttl time.Duration) bool {
	ok, err := r.client.SetNX(ctx, clave, "1", ttl).Result()
	return err == nil && ok
}

// ScanPresencia obtiene el snapshot actual de usuarios en línea filtrados por salaID
// consultando presence:salas:* con SCAN y validando que presence:{usuario} tenga TTL vivo.
func (r *RedisBroker) ScanPresencia(ctx context.Context, salaID string) ([]PresenciaItem, error) {
	var res []PresenciaItem
	var cursor uint64
	for {
		claves, siguiente, err := r.client.Scan(ctx, cursor, prefijoClavePresenciaSala+"*", 100).Result()
		if err != nil {
			return nil, fmt.Errorf("SCAN %s*: %w", prefijoClavePresenciaSala, err)
		}
		for _, k := range claves {
			salaVal, err := r.client.Get(ctx, k).Result()
			if err != nil || salaVal != salaID {
				continue
			}
			usuario := strings.TrimPrefix(k, prefijoClavePresenciaSala)
			clavePresencia := ClavePresencia(usuario)
			val, err := r.client.Get(ctx, clavePresencia).Result()
			if err != nil {
				continue
			}
			ttl, err := r.client.TTL(ctx, clavePresencia).Result()
			if err != nil || ttl <= 0 {
				continue
			}
			var vp ValorPresencia
			_ = json.Unmarshal([]byte(val), &vp)
			res = append(res, PresenciaItem{
				Usuario:       usuario,
				Instancia:     vp.Instancia,
				ActualizadoEn: vp.ActualizadoEn,
				TTLSegundos:   int64(ttl.Seconds()),
			})
		}
		cursor = siguiente
		if cursor == 0 {
			break
		}
	}
	return res, nil
}

// Cerrar libera la conexión con Redis al apagar el servidor.
func (r *RedisBroker) Cerrar() {
	r.cerrarPubSub()
	_ = r.client.Close()
}
