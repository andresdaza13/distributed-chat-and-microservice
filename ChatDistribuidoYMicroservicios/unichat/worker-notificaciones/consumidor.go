package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	ExchangeChatEvents = "chat.events"
	ExchangeDLX        = "chat.dlx"
	ColaHistorial      = "q.historial"
	ColaNotificaciones = "q.notificaciones"
	ColaDLQ            = "q.dlq"
	RoutingKeyDLQ      = "dlq"

	EstadoConectado    = "conectado"
	EstadoReconectando = "reconectando"
)

// Consumidor escucha la cola durable q.notificaciones con ACK manual y reconexión automática.
type Consumidor struct {
	rabbitURL  string
	mgmtURL    string
	instancia  string
	procesador *Procesador

	mu     sync.RWMutex
	estado string
}

// NuevoConsumidor crea el consumidor AMQP para worker-notificaciones.
func NuevoConsumidor(rabbitURL, mgmtURL, instancia string, p *Procesador) *Consumidor {
	return &Consumidor{
		rabbitURL:  rabbitURL,
		mgmtURL:    strings.TrimRight(mgmtURL, "/"),
		instancia:  instancia,
		procesador: p,
		estado:     EstadoReconectando,
	}
}

// Estado retorna "conectado" o "reconectando".
func (c *Consumidor) Estado() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.estado
}

func (c *Consumidor) setEstado(e string) {
	c.mu.Lock()
	c.estado = e
	c.mu.Unlock()
}

// Ejecutar mantiene el loop de conexión y consumo hasta que ctx se cancele.
func (c *Consumidor) Ejecutar(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		c.setEstado(EstadoReconectando)
		if err := c.ciclo(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("desconexión de RabbitMQ en worker, reintentando en 3s", "instancia", c.instancia, "err", err)
			c.setEstado(EstadoReconectando)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(3 * time.Second):
		}
	}
}

func (c *Consumidor) ciclo(ctx context.Context) error {
	conn, err := amqp.Dial(c.rabbitURL)
	if err != nil {
		return err
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	if err := declararTopologiaRabbit(ch); err != nil {
		return err
	}
	if err := ch.Qos(1, 0, false); err != nil {
		return err
	}

	entregas, err := ch.Consume(ColaNotificaciones, "", false, false, false, false, nil)
	if err != nil {
		return err
	}

	c.setEstado(EstadoConectado)
	slog.Info("worker conectado y consumiendo cola", "cola", ColaNotificaciones, "instancia", c.instancia)

	cierre := conn.NotifyClose(make(chan *amqp.Error, 1))
	for {
		select {
		case <-ctx.Done():
			return nil
		case amqpErr := <-cierre:
			if amqpErr != nil {
				return amqpErr
			}
			return errors.New("conexión RabbitMQ cerrada")
		case msg, ok := <-entregas:
			if !ok {
				return errors.New("canal de entregas cerrado")
			}
			ack := c.procesador.Procesar(ctx, msg.Body)
			if ack {
				if err := msg.Ack(false); err != nil {
					slog.Error("error enviando ACK", "instancia", c.instancia, "err", err)
				}
			} else if ctx.Err() != nil {
				// Cancelación de contexto durante el apagado -> NACK con requeue=true para no perder mensajes en DLQ.
				slog.Warn("reencolando mensaje por cancelación de contexto", "instancia", c.instancia)
				if err := msg.Nack(false, true); err != nil {
					slog.Error("error enviando NACK con requeue", "instancia", c.instancia, "err", err)
				}
			} else {
				// Reintentos agotados o payload inválido -> NACK sin requeue -> chat.dlx -> q.dlq.
				if err := msg.Nack(false, false); err != nil {
					slog.Error("error enviando NACK a DLQ", "instancia", c.instancia, "err", err)
				}
			}
		}
	}
}

// MensajesPendientes consulta la Management API de RabbitMQ para obtener el tamaño actual de q.notificaciones.
func (c *Consumidor) MensajesPendientes(ctx context.Context) int {
	if c.mgmtURL == "" {
		return 0
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.mgmtURL+"/api/queues/%2F/"+ColaNotificaciones, nil)
	if err != nil {
		return 0
	}
	cli := &http.Client{Timeout: 2 * time.Second}
	resp, err := cli.Do(req)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0
	}
	var q struct {
		Messages int `json:"messages"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&q); err != nil {
		return 0
	}
	return q.Messages
}

func declararTopologiaRabbit(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare(ExchangeChatEvents, "fanout", true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.ExchangeDeclare(ExchangeDLX, "direct", true, false, false, false, nil); err != nil {
		return err
	}
	if _, err := ch.QueueDeclare(ColaDLQ, true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.QueueBind(ColaDLQ, RoutingKeyDLQ, ExchangeDLX, false, nil); err != nil {
		return err
	}

	argsDLQ := amqp.Table{
		"x-dead-letter-exchange":    ExchangeDLX,
		"x-dead-letter-routing-key": RoutingKeyDLQ,
	}
	for _, cola := range []string{ColaHistorial, ColaNotificaciones} {
		if _, err := ch.QueueDeclare(cola, true, false, false, false, argsDLQ); err != nil {
			return err
		}
		if err := ch.QueueBind(cola, "", ExchangeChatEvents, false, nil); err != nil {
			return err
		}
	}
	return nil
}
