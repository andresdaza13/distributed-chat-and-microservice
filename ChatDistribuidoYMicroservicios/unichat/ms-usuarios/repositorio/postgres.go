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

	"unichat/ms-usuarios/modelo"
)

//go:embed esquema.sql
var esquemaSQL string

// Migrar crea el esquema de usuarios de forma idempotente antes de atender HTTP.
func Migrar(ctx context.Context, pool *pgxpool.Pool) error {
	if _, err := pool.Exec(ctx, esquemaSQL); err != nil {
		logearErrorPG("migracion_usuarios", err)
		return fmt.Errorf("migración usuarios: %w", err)
	}
	slog.Info("esquema aplicado", "servicio", "ms-usuarios", "tablas", []string{"usuarios"})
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

func (r *PostgresRepositorio) Crear(ctx context.Context, u modelo.Usuario) error {
	nombreNormalizado := strings.ToLower(strings.TrimSpace(u.Nombre))
	const q = `INSERT INTO usuarios (id, nombre, nombre_normalizado, creado_en) VALUES ($1, $2, $3, $4)`
	_, err := r.pool.Exec(ctx, q, u.ID, u.Nombre, nombreNormalizado, u.CreadoEn)
	if err != nil {
		return mapearErrorPG("crear_usuario", err)
	}
	return nil
}

func (r *PostgresRepositorio) BuscarPorNombre(ctx context.Context, nombre string) (modelo.Usuario, error) {
	nombreNormalizado := strings.ToLower(strings.TrimSpace(nombre))
	const q = `SELECT id::text, nombre, creado_en FROM usuarios WHERE nombre_normalizado = $1`
	var u modelo.Usuario
	err := r.pool.QueryRow(ctx, q, nombreNormalizado).Scan(&u.ID, &u.Nombre, &u.CreadoEn)
	if errors.Is(err, pgx.ErrNoRows) {
		return modelo.Usuario{}, ErrUsuarioNoEncontrado
	}
	if err != nil {
		return modelo.Usuario{}, mapearErrorPG("buscar_usuario", err)
	}
	return u, nil
}

func (r *PostgresRepositorio) Listar(ctx context.Context) ([]modelo.Usuario, error) {
	const q = `SELECT id::text, nombre, creado_en FROM usuarios ORDER BY creado_en ASC`
	rows, err := r.pool.Query(ctx, q)
	if err != nil {
		return nil, mapearErrorPG("listar_usuarios", err)
	}
	defer rows.Close()

	var lista []modelo.Usuario
	for rows.Next() {
		var u modelo.Usuario
		if err := rows.Scan(&u.ID, &u.Nombre, &u.CreadoEn); err != nil {
			return nil, mapearErrorPG("leer_usuario", err)
		}
		lista = append(lista, u)
	}
	if err := rows.Err(); err != nil {
		return nil, mapearErrorPG("iterar_usuarios", err)
	}
	return lista, nil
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
