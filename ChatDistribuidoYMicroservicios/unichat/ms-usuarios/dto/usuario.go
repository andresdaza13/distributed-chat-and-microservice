package dto

// RegistrarUsuarioRequest es el cuerpo esperado en POST /api/usuarios.
type RegistrarUsuarioRequest struct {
	Nombre string `json:"nombre"`
}

// UsuarioDTO es el contrato JSON público de un usuario.
type UsuarioDTO struct {
	ID        string `json:"id"`
	Nombre    string `json:"nombre"`
	CreadoEn  string `json:"creadoEn"`
	Instancia string `json:"instancia,omitempty"`
}

// ListaUsuariosDTO es la respuesta de GET /api/usuarios.
type ListaUsuariosDTO struct {
	Instancia string       `json:"instancia"`
	Usuarios  []UsuarioDTO `json:"usuarios"`
}
