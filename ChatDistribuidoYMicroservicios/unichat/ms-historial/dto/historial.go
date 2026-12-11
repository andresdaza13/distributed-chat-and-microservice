package dto

// EventoChatDTO representa el payload recibido desde RabbitMQ (exchange chat.events).
type EventoChatDTO struct {
	EventID            string `json:"eventId"`
	Tipo               string `json:"tipo"`
	SalaID             string `json:"salaId"`
	SalaNombre         string `json:"salaNombre"`
	Usuario            string `json:"usuario"`
	Contenido          string `json:"contenido"`
	NotificacionActiva bool   `json:"notificacion_activa"`
	Instancia          string `json:"instancia"`
	EnviadoEn          string `json:"enviadoEn"`
}

// MensajeDTO es el contrato JSON público de un mensaje en el historial.
type MensajeDTO struct {
	ID        string `json:"id"`
	SalaID    string `json:"salaId"`
	Usuario   string `json:"usuario"`
	Contenido string `json:"contenido"`
	Instancia string `json:"instancia"`
	EnviadoEn string `json:"enviadoEn"`
}

// PaginaHistorialDTO es la respuesta paginada de GET /api/historial/{salaId}.
type PaginaHistorialDTO struct {
	SalaID         string       `json:"salaId"`
	Page           int          `json:"page"`
	Size           int          `json:"size"`
	TotalElementos int64        `json:"totalElementos"`
	TotalPaginas   int          `json:"totalPaginas"`
	Mensajes       []MensajeDTO `json:"mensajes"`
}
