package repositorio

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"unichat/ms-salas/modelo"
)

//go:embed esquema.sql
var esquemaSQL string

// Migrar crea las tablas e índices de salas de forma idempotente antes de atender HTTP.
func Migrar(ctx context.Context, pool *pgxpool.Pool) error {
	if _, err := pool.Exec(ctx, esquemaSQL); err != nil {
		logearErrorPG("migracion_salas", err)
		return fmt.Errorf("migración salas: %w", err)
	}
	slog.Info("esquema aplicado", "servicio", "ms-salas", "tablas", []string{"salas", "salas_miembros"})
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

func (r *PostgresRepositorio) Crear(ctx context.Context, s modelo.Sala) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return mapearErrorPG("iniciar_tx_sala", err, false)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	const qSala = `
		INSERT INTO salas (id, nombre, creada_por, notificacion_activa, creada_en)
		VALUES ($1, $2, $3, $4, $5)`
	if _, err := tx.Exec(ctx, qSala, s.ID, s.Nombre, s.CreadaPor, s.NotificacionActiva, s.CreadaEn); err != nil {
		return mapearErrorPG("crear_sala", err, false)
	}

	const qMiembro = `
		INSERT INTO salas_miembros (sala_id, usuario)
		VALUES ($1, $2)
		ON CONFLICT (sala_id, usuario) DO NOTHING`
	for _, m := range s.Miembros {
		usuarioNorm := strings.ToLower(strings.TrimSpace(m))
		if _, err := tx.Exec(ctx, qMiembro, s.ID, usuarioNorm); err != nil {
			return mapearErrorPG("insertar_miembro_inicial", err, false)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return mapearErrorPG("commit_sala", err, false)
	}
	return nil
}

func (r *PostgresRepositorio) Listar(ctx context.Context) ([]modelo.Sala, error) {
	const q = `
		SELECT s.id::text, s.nombre, s.creada_por, s.notificacion_activa, s.creada_en,
		       COALESCE(ARRAY_AGG(m.usuario ORDER BY m.usuario ASC) FILTER (WHERE m.usuario IS NOT NULL), '{}')
		FROM salas s
		LEFT JOIN salas_miembros m ON m.sala_id = s.id
		GROUP BY s.id
		ORDER BY s.creada_en ASC`
	rows, err := r.pool.Query(ctx, q)
	if err != nil {
		return nil, mapearErrorPG("listar_salas", err, false)
	}
	defer rows.Close()

	var lista []modelo.Sala
	for rows.Next() {
		var s modelo.Sala
		if err := rows.Scan(&s.ID, &s.Nombre, &s.CreadaPor, &s.NotificacionActiva, &s.CreadaEn, &s.Miembros); err != nil {
			return nil, mapearErrorPG("leer_sala", err, false)
		}
		lista = append(lista, s)
	}
	if err := rows.Err(); err != nil {
		return nil, mapearErrorPG("iterar_salas", err, false)
	}
	return lista, nil
}

func (r *PostgresRepositorio) BuscarPorID(ctx context.Context, id string) (modelo.Sala, error) {
	const q = `
		SELECT s.id::text, s.nombre, s.creada_por, s.notificacion_activa, s.creada_en,
		       COALESCE(ARRAY_AGG(m.usuario ORDER BY m.usuario ASC) FILTER (WHERE m.usuario IS NOT NULL), '{}')
		FROM salas s
		LEFT JOIN salas_miembros m ON m.sala_id = s.id
		WHERE s.id = $1::uuid
		GROUP BY s.id`
	var s modelo.Sala
	err := r.pool.QueryRow(ctx, q, id).Scan(&s.ID, &s.Nombre, &s.CreadaPor, &s.NotificacionActiva, &s.CreadaEn, &s.Miembros)
	if errors.Is(err, pgx.ErrNoRows) {
		return modelo.Sala{}, ErrSalaNoEncontrada
	}
	if err != nil {
		return modelo.Sala{}, mapearErrorPG("buscar_sala", err, true)
	}
	return s, nil
}

func (r *PostgresRepositorio) Unirse(ctx context.Context, salaID, usuario string) (modelo.Sala, error) {
	usuarioNorm := strings.ToLower(strings.TrimSpace(usuario))
	const q = `
		INSERT INTO salas_miembros (sala_id, usuario)
		VALUES ($1::uuid, $2)
		ON CONFLICT (sala_id, usuario) DO NOTHING`
	if _, err := r.pool.Exec(ctx, q, salaID, usuarioNorm); err != nil {
		return modelo.Sala{}, mapearErrorPG("unirse_sala", err, true)
	}
	return r.BuscarPorID(ctx, salaID)
}

func (r *PostgresRepositorio) ActualizarNotificacion(ctx context.Context, salaID string, activa bool) (modelo.Sala, error) {
	const q = `UPDATE salas SET notificacion_activa = $2 WHERE id = $1::uuid`
	res, err := r.pool.Exec(ctx, q, salaID, activa)
	if err != nil {
		return modelo.Sala{}, mapearErrorPG("actualizar_notificacion_sala", err, true)
	}
	if res.RowsAffected() == 0 {
		return modelo.Sala{}, ErrSalaNoEncontrada
	}
	return r.BuscarPorID(ctx, salaID)
}

func mapearErrorPG(operacion string, err error, idComoNoEncontrado bool) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "23505":
			return ErrDuplicado
		case "23503":
			return ErrSalaNoEncontrada
		case "23502":
			return ErrDatosInvalidos
		case "22P02":
			if idComoNoEncontrado {
				return ErrSalaNoEncontrada
			}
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
