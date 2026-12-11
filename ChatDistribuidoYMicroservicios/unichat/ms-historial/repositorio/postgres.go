package repositorio

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"unichat/ms-historial/modelo"
)

//go:embed esquema.sql
var esquemaSQL string

// Migrar crea la tabla e índices de mensajes de forma idempotente antes de atender HTTP.
func Migrar(ctx context.Context, pool *pgxpool.Pool) error {
	if _, err := pool.Exec(ctx, esquemaSQL); err != nil {
		logearErrorPG("migracion_historial", err)
		return fmt.Errorf("migración historial: %w", err)
	}
	slog.Info("esquema aplicado", "servicio", "ms-historial", "tablas", []string{"mensajes"})
	return nil
}

// PostgresRepositorio implementa Repositorio sobre PostgreSQL.
type PostgresRepositorio struct {
	pool *pgxpool.Pool
}

// NuevoPostgres crea un repositorio respaldado por PostgreSQL.
func NuevoPostgres(pool *pgxpool.Pool) *PostgresRepositorio {
	return &PostgresRepositorio{pool: pool}
}

func (r *PostgresRepositorio) GuardarIdempotente(ctx context.Context, m modelo.Mensaje) error {
	const q = `
		INSERT INTO mensajes (id, event_id, sala_id, usuario, contenido, instancia, enviado_en)
		VALUES ($1::uuid, $2::uuid, $3::uuid, $4, $5, $6, $7)
		ON CONFLICT (event_id) DO NOTHING`
	if _, err := r.pool.Exec(ctx, q, m.EventID, m.EventID, m.SalaID, m.Usuario, m.Contenido, m.Instancia, m.EnviadoEn); err != nil {
		return mapearErrorPG("guardar_mensaje", err)
	}
	return nil
}

func (r *PostgresRepositorio) ConsultarPorSala(ctx context.Context, salaID string, page, size int) ([]modelo.Mensaje, int64, error) {
	const qTotal = `SELECT COUNT(*) FROM mensajes WHERE sala_id = $1::uuid`
	var total int64
	if err := r.pool.QueryRow(ctx, qTotal, salaID).Scan(&total); err != nil {
		return nil, 0, mapearErrorPG("contar_mensajes", err)
	}

	offset := page * size
	const qDatos = `
		SELECT event_id::text, sala_id::text, usuario, contenido, instancia, enviado_en
		FROM mensajes
		WHERE sala_id = $1::uuid
		ORDER BY enviado_en DESC, event_id DESC
		LIMIT $2 OFFSET $3`
	rows, err := r.pool.Query(ctx, qDatos, salaID, size, offset)
	if err != nil {
		return nil, 0, mapearErrorPG("consultar_historial", err)
	}
	defer rows.Close()

	var mensajes []modelo.Mensaje
	for rows.Next() {
		var m modelo.Mensaje
		if err := rows.Scan(&m.EventID, &m.SalaID, &m.Usuario, &m.Contenido, &m.Instancia, &m.EnviadoEn); err != nil {
			return nil, 0, mapearErrorPG("leer_mensaje", err)
		}
		mensajes = append(mensajes, m)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, mapearErrorPG("iterar_mensajes", err)
	}

	// Invertir para entregar orden cronológico ascendente dentro de la página solicitada.
	for i, j := 0, len(mensajes)-1; i < j; i, j = i+1, j-1 {
		mensajes[i], mensajes[j] = mensajes[j], mensajes[i]
	}
	return mensajes, total, nil
}

func mapearErrorPG(operacion string, err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "23505":
			return ErrDuplicado
		case "23503":
			return ErrReferenciaNoEncontrada
		case "23502", "22P02":
			return ErrDatosInvalidos
		}
	}
	logearErrorPG(operacion, err)
	return fmt.Errorf("%s: %w", operacion, err)
}

func logearErrorPG(operacion string, err error) {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		slog.Error("error de PostgreSQL",
			"operacion", operacion,
			"pg_code", pgErr.Code,
			"pg_message", pgErr.Message,
			"pg_detail", pgErr.Detail,
			"err", err,
		)
		return
	}
	slog.Error("error de base de datos", "operacion", operacion, "err", err)
}
