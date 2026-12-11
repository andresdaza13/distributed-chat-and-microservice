package dto

// CrearSalaRequest es el cuerpo de POST /api/salas.
type CrearSalaRequest struct {
	Nombre             string `json:"nombre"`
	CreadaPor          string `json:"creadaPor"`
	NotificacionActiva bool   `json:"notificacion_activa"`
}

// UnirseSalaRequest es el cuerpo de POST /api/salas/{id}/unirse.
type UnirseSalaRequest struct {
	Usuario string `json:"usuario"`
}

// ActualizarNotificacionRequest es el cuerpo de PATCH /api/salas/{id}/notificaciones.
type ActualizarNotificacionRequest struct {
	NotificacionActiva bool `json:"notificacion_activa"`
}

// SalaDTO es el contrato JSON público de una sala.
type SalaDTO struct {
	ID                 string   `json:"id"`
	Nombre             string   `json:"nombre"`
	CreadaPor          string   `json:"creadaPor"`
	NotificacionActiva bool     `json:"notificacion_activa"`
	Miembros           []string `json:"miembros"`
	CreadaEn           string   `json:"creadaEn"`
}
