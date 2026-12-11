package modelo

import "time"

// Sala representa una sala de chat persistida en postgres-salas.
type Sala struct {
	ID                 string
	Nombre             string
	CreadaPor          string
	NotificacionActiva bool
	Miembros           []string
	CreadaEn           time.Time
}
