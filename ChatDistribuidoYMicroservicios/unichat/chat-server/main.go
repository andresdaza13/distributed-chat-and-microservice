package main

import (
	"context"
	"log"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"

	"unichat/shared/web"
)

func main() {
	servicio := web.Env("SERVICE_NAME", "chat-server")
	puerto := web.EnvInt("PORT", 8090)
	inst := web.NuevaInstancia(servicio)
	log.SetPrefix("[" + inst.ID + "] ")

	redisURL := web.Env("REDIS_URL", "redis://localhost:6379/0")
	rabbitURL := web.Env("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
	salasURL := web.Env("SALAS_URL", "http://ms-salas:8082")

	ctx, cancelar := context.WithCancel(context.Background())
	defer cancelar()

	var hub *Hub
	broker, err := NuevoRedisBroker(
		redisURL,
		inst.ID,
		func(canal string, payload []byte) {
			if hub != nil {
				hub.EntregarDesdeRedis(canal, payload)
			}
		},
		func(clave string) {
			if hub != nil {
				hub.ProcesarExpiracion(ctx, clave)
			}
		},
	)
	if err != nil {
		slog.Error("configuración Redis inválida", "instancia", inst.ID, "err", err)
		os.Exit(1)
	}

	rabbit := NuevoPublicadorRabbit(rabbitURL, inst.ID)
	hub = NuevoHub(inst.ID, broker, rabbit)
	hub.SetProveedorSalas(NuevoClienteSalasHTTP(salasURL))

	go broker.Iniciar(ctx)
	go rabbit.Iniciar(ctx)

	mux := http.NewServeMux()
	NuevoServidorChat(inst.ID, hub, broker, rabbit).Registrar(mux)

	// Sin ReadTimeout/WriteTimeout globales para no cortar conexiones WebSocket de larga duración.
	srv := &http.Server{
		Addr:              ":" + strconv.Itoa(puerto),
		Handler:           inst.Middleware(mux),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	slog.Info("chat-server iniciado", "instancia", inst.ID, "puerto", puerto, "redis", redisURL)

	web.Ejecutar(srv, func(_ context.Context) {
		cancelar()
		broker.Cerrar()
	})
}
