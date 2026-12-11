package modelo

import "time"

// Usuario representa la entidad persistida en postgres-usuarios.
type Usuario struct {
	ID       string
	Nombre   string
	CreadoEn time.Time
}
