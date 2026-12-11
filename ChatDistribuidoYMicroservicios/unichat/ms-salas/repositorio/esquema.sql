CREATE TABLE IF NOT EXISTS salas (
    id UUID PRIMARY KEY,
    nombre TEXT NOT NULL,
    creada_por TEXT NOT NULL,
    notificacion_activa BOOLEAN NOT NULL DEFAULT false,
    creada_en TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_salas_nombre_norm ON salas (LOWER(TRIM(nombre)));

CREATE TABLE IF NOT EXISTS salas_miembros (
    sala_id UUID NOT NULL REFERENCES salas(id) ON DELETE CASCADE,
    usuario TEXT NOT NULL,
    PRIMARY KEY (sala_id, usuario)
);
