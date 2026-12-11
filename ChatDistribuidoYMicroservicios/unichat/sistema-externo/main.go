package main

import (
	"context"
	"log"
	"log/slog"
	"net/http"
	"os"

	"unichat/shared/web"
)

func main() {
	servicio := web.Env("SERVICE_NAME", "sistema-externo")
	puerto := web.EnvInt("PORT", 8080)
	inst := web.NuevaInstancia(servicio)
	log.SetPrefix("[" + inst.ID + "] ")

	redisURL := web.Env("REDIS_URL", "redis://localhost:6379/0")
	dedup, err := NuevoRedisDedup(redisURL)
	if err != nil {
		slog.Error("configuración Redis inválida", "instancia", inst.ID, "err", err)
		os.Exit(1)
	}

	mux := http.NewServeMux()
	NuevoServidorExterno(inst.ID, dedup).Registrar(mux)

	slog.Info("sistema-externo iniciado", "instancia", inst.ID, "puerto", puerto, "redis", redisURL)
	web.Ejecutar(web.NuevoServidor(puerto, inst.Middleware(mux)), func(_ context.Context) {
		dedup.Cerrar()
	})
}
