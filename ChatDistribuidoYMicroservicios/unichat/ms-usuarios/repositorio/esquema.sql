CREATE TABLE IF NOT EXISTS usuarios (
    id UUID PRIMARY KEY,
    nombre TEXT NOT NULL,
    nombre_normalizado TEXT UNIQUE NOT NULL,
    creado_en TIMESTAMPTZ NOT NULL DEFAULT now()
);
