package basedatos

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Conectar abre un pool de PostgreSQL con reintentos para tolerar el arranque
// concurrente de contenedores en Docker Compose.
func Conectar(ctx context.Context, dsn string, intentos int) (*pgxpool.Pool, error) {
	if intentos <= 0 {
		intentos = 1
	}
	var ultimoErr error
	for i := 1; i <= intentos; i++ {
		cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		pool, err := pgxpool.New(cctx, dsn)
		if err == nil {
			err = pool.Ping(cctx)
			if err == nil {
				cancel()
				return pool, nil
			}
			pool.Close()
		}
		cancel()
		ultimoErr = err
		log.Printf("esperando PostgreSQL (intento %d/%d): %v", i, intentos, err)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	return nil, fmt.Errorf("no se pudo conectar a PostgreSQL: %w", ultimoErr)
}
