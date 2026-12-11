package main

// MensajeEntrante es el JSON que envía un cliente WebSocket a chat-server.
// Soporta tipo: "heartbeat", "typing", "mensaje" (o vacío para compatibilidad).
type MensajeEntrante struct {
	Tipo               string `json:"tipo,omitempty"`
	Contenido          string `json:"contenido,omitempty"`
	SalaNombre         string `json:"salaNombre,omitempty"`
	NotificacionActiva bool   `json:"notificacion_activa,omitempty"`
}

// EventoChat es el payload publicado tanto en Redis (chat:sala:{id}) como en RabbitMQ (chat.events).
type EventoChat struct {
	EventID            string `json:"eventId"`
	Tipo               string `json:"tipo"`
	SalaID             string `json:"salaId"`
	SalaNombre         string `json:"salaNombre,omitempty"`
	Usuario            string `json:"usuario"`
	Contenido          string `json:"contenido"`
	NotificacionActiva bool   `json:"notificacion_activa"`
	Instancia          string `json:"instancia"`
	EnviadoEn          string `json:"enviadoEn"`
}

// EventoPresencia es el evento incremental enviado en chat:presence:{salaId}.
type EventoPresencia struct {
	Tipo    string `json:"tipo"` // "usuario_en_linea" | "usuario_fuera_linea"
	Usuario string `json:"usuario"`
	SalaID  string `json:"salaId,omitempty"`
}

// EventoTyping es el evento efímero enviado en chat:typing:{salaId}.
type EventoTyping struct {
	Tipo    string `json:"tipo"` // "usuario_escribiendo" | "usuario_dejo_escribir"
	Usuario string `json:"usuario"`
	SalaID  string `json:"salaId,omitempty"`
}

// ValorPresencia es el JSON almacenado en la clave Redis presence:{usuario} con TTL 30s.
type ValorPresencia struct {
	Instancia     string `json:"instancia"`
	ActualizadoEn string `json:"actualizadoEn"`
}

// PresenciaItem representa una entrada del snapshot GET /api/presencia/{salaId}.
type PresenciaItem struct {
	Usuario       string `json:"usuario"`
	Instancia     string `json:"instancia"`
	ActualizadoEn string `json:"actualizadoEn"`
	TTLSegundos   int64  `json:"ttlSegundos"`
}
