package mensajeria

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"unichat/ms-historial/dto"
	"unichat/ms-historial/fachada"
)

const (
	ExchangeEventos = "chat.events"
	ExchangeDLX     = "chat.dlx"
	ColaHistorial   = "q.historial"
	ColaDLQ         = "q.dlq"
	RoutingKeyDLQ   = "dlq"
)

// EstadoRabbit representa el estado de conexión reportado por /health.
type EstadoRabbit string

const (
	EstadoConectado    EstadoRabbit = "conectado"
	EstadoReconectando EstadoRabbit = "reconectando"
	EstadoCaido        EstadoRabbit = "caído"
)

// Consumidor escucha la cola q.historial con ACK manual y reconexión automática.
type Consumidor struct {
	url     string
	fachada *fachada.Fachada

	mu     sync.RWMutex
	estado EstadoRabbit
}

// NuevoConsumidor crea un consumidor RabbitMQ para ms-historial.
func NuevoConsumidor(url string, f *fachada.Fachada) *Consumidor {
	return &Consumidor{
		url:     url,
		fachada: f,
		estado:  EstadoReconectando,
	}
}

// Estado devuelve el estado actual de la conexión con RabbitMQ.
func (c *Consumidor) Estado() EstadoRabbit {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.estado
}

func (c *Consumidor) setEstado(e EstadoRabbit) {
	c.mu.Lock()
	c.estado = e
	c.mu.Unlock()
}

// Ejecutar mantiene el consumidor activo hasta que el contexto se cancele.
func (c *Consumidor) Ejecutar(ctx context.Context) {
	primeraVez := true
	for {
		if ctx.Err() != nil {
			c.setEstado(EstadoCaido)
			return
		}
		if !primeraVez {
			c.setEstado(EstadoReconectando)
		}
		primeraVez = false

		if err := c.consumirCiclo(ctx); err != nil && ctx.Err() == nil {
			log.Printf("[RABBIT] desconexión: %v (reintentando en 3 s)", err)
			c.setEstado(EstadoCaido)
		}

		select {
		case <-ctx.Done():
			c.setEstado(EstadoCaido)
			return
		case <-time.After(3 * time.Second):
		}
	}
}

func (c *Consumidor) consumirCiclo(ctx context.Context) error {
	conn, err := amqp.Dial(c.url)
	if err != nil {
		return err
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	if err := declararTopologia(ch); err != nil {
		return err
	}
	if err := ch.Qos(10, 0, false); err != nil {
		return err
	}

	entregas, err := ch.Consume(ColaHistorial, "", false, false, false, false, nil)
	if err != nil {
		return err
	}

	c.setEstado(EstadoConectado)
	log.Printf("[RABBIT] conectado y consumiendo cola %s", ColaHistorial)

	cierreConn := conn.NotifyClose(make(chan *amqp.Error, 1))
	for {
		select {
		case <-ctx.Done():
			return nil
		case amqpErr := <-cierreConn:
			if amqpErr != nil {
				return amqpErr
			}
			return errors.New("conexión RabbitMQ cerrada")
		case msg, ok := <-entregas:
			if !ok {
				return errors.New("canal de entregas cerrado")
			}
			c.procesarMensaje(ctx, msg)
		}
	}
}

func (c *Consumidor) procesarMensaje(ctx context.Context, msg amqp.Delivery) {
	var ev dto.EventoChatDTO
	if err := json.Unmarshal(msg.Body, &ev); err != nil {
		log.Printf("[RABBIT] JSON ilegible -> DLQ: %v", err)
		_ = msg.Nack(false, false)
		return
	}

	pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if err := c.fachada.RegistrarEvento(pctx, ev); err != nil {
		if errors.Is(err, fachada.ErrEventoInvalido) {
			log.Printf("[RABBIT] evento inválido %s -> DLQ: %v", ev.EventID, err)
			_ = msg.Nack(false, false)
			return
		}
		log.Printf("[RABBIT] error transitorio guardando evento %s (requeue): %v", ev.EventID, err)
		_ = msg.Nack(false, true)
		return
	}

	if err := msg.Ack(false); err != nil {
		log.Printf("[RABBIT] error enviando ACK para %s: %v", ev.EventID, err)
	}
}

func declararTopologia(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare(ExchangeEventos, "fanout", true, false, false, false, nil); err != nil {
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
	args := amqp.Table{
		"x-dead-letter-exchange":    ExchangeDLX,
		"x-dead-letter-routing-key": RoutingKeyDLQ,
	}
	if _, err := ch.QueueDeclare(ColaHistorial, true, false, false, false, args); err != nil {
		return err
	}
	return ch.QueueBind(ColaHistorial, "", ExchangeEventos, false, nil)
}
