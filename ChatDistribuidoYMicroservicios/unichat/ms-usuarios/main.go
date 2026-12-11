package main

import (
	"context"
	"log"
	"log/slog"
	"net/http"
	"os"

	"unichat/ms-usuarios/controlador"
	"unichat/ms-usuarios/fachada"
	"unichat/ms-usuarios/repositorio"
	"unichat/shared/basedatos"
	"unichat/shared/web"
)

func main() {
	servicio := web.Env("SERVICE_NAME", "ms-usuarios")
	puerto := web.EnvInt("PORT", 8081)
	inst := web.NuevaInstancia(servicio)
	log.SetPrefix("[" + inst.ID + "] ")

	ctx := context.Background()
	repo, cerrar := iniciarRepositorio(ctx, inst.ID)
	if cerrar != nil {
		defer cerrar()
	}

	fach := fachada.Nueva(repo, inst.ID)
	mux := http.NewServeMux()
	controlador.Nuevo(fach, inst.ID).Registrar(mux)
	inst.Registrar(mux)

	web.Ejecutar(web.NuevoServidor(puerto, inst.Middleware(mux)), nil)
}

func iniciarRepositorio(ctx context.Context, instancia string) (repositorio.Repositorio, func()) {
	if web.Env("REPOSITORIO", "postgres") == "memoria" {
		slog.Info("usando repositorio en memoria (modo pruebas)", "instancia", instancia)
		return repositorio.NuevoMemoria(), nil
	}

	dsn := web.Env("DATABASE_URL", "postgres://unichat:unichat@localhost:5433/usuarios?sslmode=disable")
	pool, err := basedatos.Conectar(ctx, dsn, 15)
	if err != nil {
		slog.Error("no se pudo conectar a PostgreSQL", "instancia", instancia, "err", err)
		os.Exit(1)
	}
	if err := repositorio.Migrar(ctx, pool); err != nil {
		pool.Close()
		slog.Error("error aplicando esquema SQL", "instancia", instancia, "err", err)
		os.Exit(1)
	}
	return repositorio.NuevoPostgres(pool), pool.Close
}
