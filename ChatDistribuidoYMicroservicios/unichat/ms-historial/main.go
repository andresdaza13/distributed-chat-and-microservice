package main

import (
	"context"
	"log"
	"log/slog"
	"net/http"
	"os"

	"unichat/ms-historial/controlador"
	"unichat/ms-historial/fachada"
	"unichat/ms-historial/mensajeria"
	"unichat/ms-historial/repositorio"
	"unichat/shared/basedatos"
	"unichat/shared/web"
)

func main() {
	servicio := web.Env("SERVICE_NAME", "ms-historial")
	puerto := web.EnvInt("PORT", 8083)
	inst := web.NuevaInstancia(servicio)
	log.SetPrefix("[" + inst.ID + "] ")

	ctx, cancelar := context.WithCancel(context.Background())
	defer cancelar()

	repo, cerrar := iniciarRepositorio(ctx, inst.ID)
	if cerrar != nil {
		defer cerrar()
	}

	fach := fachada.Nueva(repo)
	rabbitURL := web.Env("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
	consumidor := mensajeria.NuevoConsumidor(rabbitURL, fach)
	go consumidor.Ejecutar(ctx)

	mux := http.NewServeMux()
	controlador.Nuevo(fach, consumidor, inst.ID).Registrar(mux)

	web.Ejecutar(web.NuevoServidor(puerto, inst.Middleware(mux)), func(_ context.Context) {
		cancelar()
	})
}

func iniciarRepositorio(ctx context.Context, instancia string) (repositorio.Repositorio, func()) {
	if web.Env("REPOSITORIO", "postgres") == "memoria" {
		slog.Info("usando repositorio en memoria (modo pruebas)", "instancia", instancia)
		return repositorio.NuevoMemoria(), nil
	}

	dsn := web.Env("DATABASE_URL", "postgres://unichat:unichat@localhost:5435/historial?sslmode=disable")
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
