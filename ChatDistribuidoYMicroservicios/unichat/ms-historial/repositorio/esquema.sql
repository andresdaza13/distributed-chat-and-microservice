CREATE TABLE IF NOT EXISTS mensajes (
    id UUID PRIMARY KEY,
    event_id UUID UNIQUE NOT NULL,
    sala_id UUID NOT NULL,
    usuario TEXT NOT NULL,
    contenido TEXT NOT NULL,
    instancia TEXT NOT NULL DEFAULT 'desconocida',
    enviado_en TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_mensajes_sala_enviado ON mensajes (sala_id, enviado_en DESC);
