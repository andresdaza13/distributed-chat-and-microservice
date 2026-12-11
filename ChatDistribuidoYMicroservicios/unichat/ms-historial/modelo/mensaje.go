package modelo

import "time"

// Mensaje representa un mensaje persistido en postgres-historial.
type Mensaje struct {
	EventID   string
	SalaID    string
	Usuario   string
	Contenido string
	Instancia string
	EnviadoEn time.Time
}
