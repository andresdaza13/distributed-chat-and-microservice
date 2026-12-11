package consul

import "context"

// Registro representa los metadatos de una instancia para Consul (stub para Fase 2/3).
type Registro struct {
	ID        string
	Nombre    string
	Direccion string
	Puerto    int
	RutaSalud string
	Etiquetas []string
}

// Cliente es un stub inactivo en Fase 1; se activará en Fase 2/3 si se usa Consul.
type Cliente struct {
	Direccion string
}

// NuevoCliente crea un stub de cliente Consul.
func NuevoCliente(direccion string) *Cliente {
	return &Cliente{Direccion: direccion}
}

// RegistrarConReintentos es no-op en Fase 1.
func (c *Cliente) RegistrarConReintentos(_ context.Context, _ Registro) error {
	return nil
}

// DarDeBaja es no-op en Fase 1.
func (c *Cliente) DarDeBaja(_ context.Context, _ string) error {
	return nil
}
