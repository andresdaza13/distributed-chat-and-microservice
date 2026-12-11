package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	prefijoCanalSala      = "chat:sala:"
	prefijoCanalPresencia = "chat:presence:"
	prefijoCanalTyping    = "chat:typing:"

	prefijoClavePresencia     = "presence:"
	prefijoClavePresenciaSala = "presence:salas:"
	prefijoClaveTyping        = "typing:"

	ttlPresencia   = 30 * time.Second
	ttlTyping      = 3 * time.Second
	throttleTyping = 1 * time.Second
)

// Cliente representa una conexión WebSocket local suscrita a una sala.
type Cliente struct {
	Usuario string
	SalaID  string
	Enviar  chan []byte
}

// NuevoCliente crea un cliente con canal de salida bufferizado.
func NuevoCliente(usuario, salaID string) *Cliente {
	return &Cliente{
		Usuario: usuario,
		SalaID:  salaID,
		Enviar:  make(chan []byte, 64),
	}
}

// Hub coordina clientes locales por sala, suscripciones dinámicas a Redis (mensajes, presencia y typing),
// claves TTL, throttling de typing, notificaciones keyspace de expiración y publicación a RabbitMQ.
type Hub struct {
	instancia string
	broker    PubSubBroker
	rabbit    PublicadorEventos
	salasProv ProveedorSalas
	ahora     func() time.Time

	mu             sync.RWMutex
	salas          map[string]map[*Cliente]struct{}
	presenciaLocal map[string]string    // usuario -> salaID (para resolver expiraciones de presence:{usuario})
	ultimoTyping   map[string]time.Time // salaID:usuario -> último SET typing a Redis (throttling >=1s)
}

// NuevoHub construye un Hub para la instancia dada.
func NuevoHub(instancia string, broker PubSubBroker, rabbit PublicadorEventos) *Hub {
	return &Hub{
		instancia:      instancia,
		broker:         broker,
		rabbit:         rabbit,
		ahora:          time.Now,
		salas:          make(map[string]map[*Cliente]struct{}),
		presenciaLocal: make(map[string]string),
		ultimoTyping:   make(map[string]time.Time),
	}
}

// SetProveedorSalas configura la fuente autoritativa de metadatos de salas (ms-salas).
func (h *Hub) SetProveedorSalas(p ProveedorSalas) {
	h.mu.Lock()
	h.salasProv = p
	h.mu.Unlock()
}

// ConsultarSala obtiene la configuración de la sala desde caché/ms-salas (fail-safe: NotificacionActiva=false).
func (h *Hub) ConsultarSala(ctx context.Context, salaID string) InfoSala {
	h.mu.RLock()
	prov := h.salasProv
	h.mu.RUnlock()
	if prov == nil {
		return InfoSala{}
	}
	info, err := prov.ObtenerSala(ctx, salaID)
	if err != nil {
		return InfoSala{NotificacionActiva: false}
	}
	return info
}

// CanalSala devuelve el canal Redis de mensajes para una sala.
func CanalSala(salaID string) string {
	return prefijoCanalSala + salaID
}

// CanalPresencia devuelve el canal Redis de presencia para una sala.
func CanalPresencia(salaID string) string {
	return prefijoCanalPresencia + salaID
}

// CanalTyping devuelve el canal Redis de indicador "escribiendo" para una sala.
func CanalTyping(salaID string) string {
	return prefijoCanalTyping + salaID
}

// ClavePresencia devuelve la clave TTL presence:{usuario}.
func ClavePresencia(usuario string) string {
	return prefijoClavePresencia + usuario
}

// ClavePresenciaSala devuelve la clave TTL presence:salas:{usuario} que asocia usuario -> salaId.
func ClavePresenciaSala(usuario string) string {
	return prefijoClavePresenciaSala + usuario
}

// ClaveTyping devuelve la clave TTL typing:{sala}:{usuario}.
func ClaveTyping(salaID, usuario string) string {
	return prefijoClaveTyping + salaID + ":" + usuario
}

// Registrar añade un cliente local a su sala, suscribe a Redis si es el primer cliente local,
// registra presence:{usuario} con TTL 30s y publica "usuario_en_linea" a chat:presence:{salaId}.
func (h *Hub) Registrar(ctx context.Context, c *Cliente) error {
	h.mu.Lock()
	clientes, existe := h.salas[c.SalaID]
	if !existe {
		clientes = make(map[*Cliente]struct{})
		h.salas[c.SalaID] = clientes
	}
	clientes[c] = struct{}{}
	esPrimero := len(clientes) == 1
	h.presenciaLocal[c.Usuario] = c.SalaID
	h.mu.Unlock()

	if esPrimero {
		if err := h.broker.Subscribe(ctx, CanalSala(c.SalaID), CanalPresencia(c.SalaID), CanalTyping(c.SalaID)); err != nil {
			h.mu.Lock()
			if set, ok := h.salas[c.SalaID]; ok {
				delete(set, c)
				if len(set) == 0 {
					delete(h.salas, c.SalaID)
				}
			}
			delete(h.presenciaLocal, c.Usuario)
			h.mu.Unlock()
			return err
		}
	}

	if err := h.setPresencia(ctx, c.Usuario, c.SalaID, "connect"); err != nil {
		slog.Warn("error escribiendo clave presence al conectar", "usuario", c.Usuario, "instancia", h.instancia, "err", err)
	}

	ev := EventoPresencia{
		Tipo:    "usuario_en_linea",
		Usuario: c.Usuario,
		SalaID:  c.SalaID,
	}
	if payload, err := json.Marshal(ev); err == nil {
		if err := h.broker.Publish(ctx, CanalPresencia(c.SalaID), payload); err != nil {
			slog.Warn("error publicando usuario_en_linea", "usuario", c.Usuario, "sala", c.SalaID, "err", err)
		}
	}
	return nil
}

// Heartbeat renueva presence:{usuario} y presence:salas:{usuario} con SET ... EX 30 sin hacer broadcast.
func (h *Hub) Heartbeat(ctx context.Context, c *Cliente) error {
	h.mu.Lock()
	h.presenciaLocal[c.Usuario] = c.SalaID
	h.mu.Unlock()
	return h.setPresencia(ctx, c.Usuario, c.SalaID, "heartbeat")
}

func (h *Hub) setPresencia(ctx context.Context, usuario, salaID, motivo string) error {
	clave := ClavePresencia(usuario)
	valBytes, err := json.Marshal(ValorPresencia{
		Instancia:     h.instancia,
		ActualizadoEn: h.ahora().UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return err
	}
	if err := h.broker.SetTTL(ctx, clave, string(valBytes), ttlPresencia); err != nil {
		return err
	}
	if err := h.broker.SetTTL(ctx, ClavePresenciaSala(usuario), salaID, ttlPresencia); err != nil {
		return err
	}
	slog.Info("ttl",
		"accion", "SET",
		"motivo", motivo,
		"clave", clave,
		"sala", salaID,
		"ex", int(ttlPresencia.Seconds()),
		"instancia", h.instancia,
	)
	return nil
}

// Desregistrar remueve un cliente local de su sala y desuscribe los canales Redis si era el último.
// Si cierreLimpio es true: ejecuta DEL presence:{usuario} y publica "usuario_fuera_linea" de inmediato.
// Si cierreLimpio es false (cierre abrupto/crash del cliente): deja expirar la clave presence:{usuario}
// para que __keyevent@0__:expired dispare "usuario_fuera_linea" automáticamente en <=30s.
func (h *Hub) Desregistrar(ctx context.Context, c *Cliente, cierreLimpio bool) error {
	h.mu.Lock()
	clientes, existe := h.salas[c.SalaID]
	esUltimo := false
	if existe {
		delete(clientes, c)
		if len(clientes) == 0 {
			delete(h.salas, c.SalaID)
			esUltimo = true
		}
	}
	if cierreLimpio {
		delete(h.presenciaLocal, c.Usuario)
	}
	h.mu.Unlock()

	if cierreLimpio {
		clave := ClavePresencia(c.Usuario)
		existe, err := h.broker.Existe(ctx, clave)
		if err != nil {
			slog.Warn("error consultando presence antes de DEL", "clave", clave, "err", err)
		} else if !existe {
			slog.Info("ttl", "accion", "DEL", "clave", clave, "ya_expirada", true, "instancia", h.instancia)
		} else if err := h.broker.Del(ctx, clave); err != nil {
			slog.Warn("error borrando presence en desconexión limpia", "clave", clave, "err", err)
		} else {
			slog.Info("ttl", "accion", "DEL", "clave", clave, "ya_expirada", false, "instancia", h.instancia)
		}
		_ = h.broker.Del(ctx, ClavePresenciaSala(c.Usuario))
		ev := EventoPresencia{
			Tipo:    "usuario_fuera_linea",
			Usuario: c.Usuario,
			SalaID:  c.SalaID,
		}
		if payload, err := json.Marshal(ev); err == nil {
			_ = h.broker.Publish(ctx, CanalPresencia(c.SalaID), payload)
		}
	} else {
		slog.Info("ttl",
			"accion", "CIERRE_ABRUPTO_ESPERANDO_EXPIRACION",
			"clave", ClavePresencia(c.Usuario),
			"sala", c.SalaID,
			"instancia", h.instancia,
		)
	}

	if esUltimo {
		return h.broker.Unsubscribe(ctx, CanalSala(c.SalaID), CanalPresencia(c.SalaID), CanalTyping(c.SalaID))
	}
	return nil
}

// RegistrarTyping aplica throttling (máximo 1 escritura por segundo por usuario/sala).
// Cuando escribe: ejecuta SET typing:{sala}:{usuario} 1 EX 3 y publica "usuario_escribiendo".
func (h *Hub) RegistrarTyping(ctx context.Context, c *Cliente) (bool, error) {
	claveThrottle := c.SalaID + ":" + c.Usuario
	claveRedis := ClaveTyping(c.SalaID, c.Usuario)
	ahora := h.ahora()

	h.mu.Lock()
	ultimo, existe := h.ultimoTyping[claveThrottle]
	if existe && ahora.Sub(ultimo) < throttleTyping {
		h.mu.Unlock()
		slog.Info("ttl",
			"accion", "THROTTLED",
			"clave", claveRedis,
			"instancia", h.instancia,
		)
		return false, nil
	}
	h.ultimoTyping[claveThrottle] = ahora
	h.mu.Unlock()

	if err := h.broker.SetTTL(ctx, claveRedis, "1", ttlTyping); err != nil {
		return false, err
	}
	slog.Info("ttl",
		"accion", "SET",
		"clave", claveRedis,
		"ex", int(ttlTyping.Seconds()),
		"instancia", h.instancia,
	)

	ev := EventoTyping{
		Tipo:    "usuario_escribiendo",
		Usuario: c.Usuario,
		SalaID:  c.SalaID,
	}
	payload, err := json.Marshal(ev)
	if err != nil {
		return false, err
	}
	if err := h.broker.Publish(ctx, CanalTyping(c.SalaID), payload); err != nil {
		return false, err
	}
	return true, nil
}

// ProcesarExpiracion atiende eventos recibidos desde __keyevent@0__:expired.
func (h *Hub) ProcesarExpiracion(ctx context.Context, clave string) {
	switch {
	case strings.HasPrefix(clave, prefijoClavePresenciaSala):
		// Ignorar expiración auxiliar de presence:salas:{usuario}; el evento de salida lo dispara presence:{usuario}.
		return

	case strings.HasPrefix(clave, prefijoClavePresencia):
		usuario := strings.TrimPrefix(clave, prefijoClavePresencia)
		h.mu.Lock()
		salaID, existe := h.presenciaLocal[usuario]
		if existe {
			delete(h.presenciaLocal, usuario)
		}
		h.mu.Unlock()

		if !existe {
			slog.Debug("ttl", "accion", "EXPIRED_PRESENCE_IGNORADO", "clave", clave, "instancia", h.instancia)
			return
		}

		ev := EventoPresencia{
			Tipo:    "usuario_fuera_linea",
			Usuario: usuario,
			SalaID:  salaID,
		}
		if payload, err := json.Marshal(ev); err == nil {
			if err := h.broker.Publish(ctx, CanalPresencia(salaID), payload); err != nil {
				slog.Error("error publicando usuario_fuera_linea tras expiración", "clave", clave, "err", err)
				return
			}
		}
		slog.Info("ttl",
			"accion", "EXPIRED",
			"clave", clave,
			"sala", salaID,
			"evento_publicado", "usuario_fuera_linea",
			"instancia", h.instancia,
		)

	case strings.HasPrefix(clave, prefijoClaveTyping):
		resto := strings.TrimPrefix(clave, prefijoClaveTyping)
		partes := strings.SplitN(resto, ":", 2)
		if len(partes) != 2 || partes[0] == "" || partes[1] == "" {
			return
		}
		salaID, usuario := partes[0], partes[1]

		// Evitar publicaciones duplicadas cuando las 3 instancias reciben la misma notificación de expiración.
		if !h.broker.AcquireDedup(ctx, "dedup:exp:"+clave, 2*time.Second) {
			return
		}

		ev := EventoTyping{
			Tipo:    "usuario_dejo_escribir",
			Usuario: usuario,
			SalaID:  salaID,
		}
		if payload, err := json.Marshal(ev); err == nil {
			if err := h.broker.Publish(ctx, CanalTyping(salaID), payload); err != nil {
				slog.Error("error publicando usuario_dejo_escribir tras expiración", "clave", clave, "err", err)
				return
			}
		}
		slog.Info("ttl",
			"accion", "EXPIRED",
			"clave", clave,
			"sala", salaID,
			"evento_publicado", "usuario_dejo_escribir",
			"instancia", h.instancia,
		)
	}
}

// PublicarMensaje genera eventId y timestamp, publica en Redis (chat:sala:{salaId}) y en RabbitMQ (chat.events).
// NO hace eco local: la entrega al emisor y al resto de clientes locales ocurre cuando Redis devuelve el PUBLISH.
func (h *Hub) PublicarMensaje(ctx context.Context, c *Cliente, msg MensajeEntrante) (EventoChat, error) {
	contenido := strings.TrimSpace(msg.Contenido)
	if contenido == "" {
		return EventoChat{}, fmt.Errorf("el contenido del mensaje no puede estar vacío")
	}

	infoSala := h.ConsultarSala(ctx, c.SalaID)
	salaNombre := infoSala.Nombre
	if salaNombre == "" {
		salaNombre = msg.SalaNombre
	}

	ev := EventoChat{
		EventID:            uuid.NewString(),
		Tipo:               "mensaje",
		SalaID:             c.SalaID,
		SalaNombre:         salaNombre,
		Usuario:            c.Usuario,
		Contenido:          contenido,
		NotificacionActiva: infoSala.NotificacionActiva,
		Instancia:          h.instancia,
		EnviadoEn:          h.ahora().UTC().Format(time.RFC3339Nano),
	}

	payload, err := json.Marshal(ev)
	if err != nil {
		return EventoChat{}, fmt.Errorf("serializar EventoChat: %w", err)
	}

	canal := CanalSala(c.SalaID)
	if err := h.broker.Publish(ctx, canal, payload); err != nil {
		return EventoChat{}, err
	}
	slog.Info("publish", "canal", canal, "eventId", ev.EventID, "instancia", h.instancia)

	if h.rabbit != nil {
		rctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		if err := h.rabbit.Publicar(rctx, payload); err != nil {
			slog.Error("error publicando en RabbitMQ", "eventId", ev.EventID, "instancia", h.instancia, "err", err)
		}
		cancel()
	}

	return ev, nil
}

// EntregarDesdeRedis recibe mensajes de chat:sala:{id}, chat:presence:{id} o chat:typing:{id}
// y los reenvía a todos los clientes WebSocket locales conectados a esa sala.
func (h *Hub) EntregarDesdeRedis(canal string, payload []byte) {
	var salaID string
	esChat := false
	switch {
	case strings.HasPrefix(canal, prefijoCanalSala):
		salaID = strings.TrimPrefix(canal, prefijoCanalSala)
		esChat = true
	case strings.HasPrefix(canal, prefijoCanalPresencia):
		salaID = strings.TrimPrefix(canal, prefijoCanalPresencia)
	case strings.HasPrefix(canal, prefijoCanalTyping):
		salaID = strings.TrimPrefix(canal, prefijoCanalTyping)
	default:
		return
	}

	h.mu.RLock()
	set := h.salas[salaID]
	clientes := make([]*Cliente, 0, len(set))
	for c := range set {
		clientes = append(clientes, c)
	}
	h.mu.RUnlock()

	for _, c := range clientes {
		select {
		case c.Enviar <- payload:
		default:
			slog.Warn("canal de salida lleno, descartando evento para cliente lento",
				"usuario", c.Usuario, "sala", salaID, "instancia", h.instancia)
		}
	}

	if esChat {
		var meta struct {
			EventID string `json:"eventId"`
		}
		_ = json.Unmarshal(payload, &meta)
		slog.Info("deliver", "canal", canal, "eventId", meta.EventID, "instancia", h.instancia, "clientes", len(clientes))
	} else {
		slog.Info("deliver", "canal", canal, "instancia", h.instancia, "clientes", len(clientes))
	}
}

// ClientesEnSala retorna el número de clientes locales conectados a una sala.
func (h *Hub) ClientesEnSala(salaID string) int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.salas[salaID])
}
