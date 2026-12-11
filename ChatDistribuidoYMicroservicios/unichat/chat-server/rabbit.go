package main

import (
	"context"
	"errors"
	"log/slog"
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
)

// PublicadorEventos abstrae el envío de eventos hacia RabbitMQ para facilitar pruebas unitarias.
type PublicadorEventos interface {
	Publicar(ctx context.Context, payload []byte) error
	Estado() string
}

// PublicadorRabbit publica eventos JSON en el exchange fanout durable chat.events con reconexión en segundo plano.
type PublicadorRabbit struct {
	url       string
	instancia string

	mu     sync.Mutex
	conn   *amqp.Connection
	ch     *amqp.Channel
	estado string
}

// NuevoPublicadorRabbit crea un publicador RabbitMQ con reconexión automática.
func NuevoPublicadorRabbit(url, instancia string) *PublicadorRabbit {
	return &PublicadorRabbit{
		url:       url,
		instancia: instancia,
		estado:    EstadoReconectando,
	}
}

// Estado devuelve "conectado", "reconectando" o "caido".
func (p *PublicadorRabbit) Estado() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.estado
}

func (p *PublicadorRabbit) setEstado(e string) {
	p.mu.Lock()
	p.estado = e
	p.mu.Unlock()
}

// Iniciar mantiene la conexión AMQP en segundo plano hasta que ctx se cancele.
func (p *PublicadorRabbit) Iniciar(ctx context.Context) {
	primera := true
	for {
		if ctx.Err() != nil {
			p.cerrar()
			return
		}
		if !primera {
			p.setEstado(EstadoReconectando)
		}
		primera = false

		if err := p.ciclo(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("desconexión de RabbitMQ, reintentando en 3s", "instancia", p.instancia, "err", err)
			p.setEstado(EstadoCaido)
		}

		select {
		case <-ctx.Done():
			p.cerrar()
			return
		case <-time.After(3 * time.Second):
		}
	}
}

func (p *PublicadorRabbit) ciclo(ctx context.Context) error {
	conn, err := amqp.Dial(p.url)
	if err != nil {
		return err
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return err
	}
	if err := declararTopologiaRabbit(ch); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return err
	}

	p.mu.Lock()
	p.conn = conn
	p.ch = ch
	p.estado = EstadoConectado
	p.mu.Unlock()

	slog.Info("RabbitMQ conectado", "exchange", ExchangeChatEvents, "instancia", p.instancia)

	cierre := conn.NotifyClose(make(chan *amqp.Error, 1))
	select {
	case <-ctx.Done():
		p.cerrar()
		return nil
	case amqpErr := <-cierre:
		p.cerrar()
		if amqpErr != nil {
			return amqpErr
		}
		return errors.New("conexión AMQP cerrada")
	}
}

func (p *PublicadorRabbit) cerrar() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ch != nil {
		_ = p.ch.Close()
		p.ch = nil
	}
	if p.conn != nil {
		_ = p.conn.Close()
		p.conn = nil
	}
}

// Publicar envía el payload JSON al exchange fanout chat.events como mensaje persistente.
func (p *PublicadorRabbit) Publicar(ctx context.Context, payload []byte) error {
	p.mu.Lock()
	ch := p.ch
	p.mu.Unlock()

	if ch == nil {
		return errors.New("RabbitMQ no conectado")
	}
	return ch.PublishWithContext(ctx, ExchangeChatEvents, "", false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Timestamp:    time.Now().UTC(),
		Body:         payload,
	})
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
