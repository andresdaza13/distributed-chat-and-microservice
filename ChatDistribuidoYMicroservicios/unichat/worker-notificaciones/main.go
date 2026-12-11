package main

import (
	"context"
	"log"
	"log/slog"
	"net/http"
	"os"
	"strings"

	"unichat/shared/web"
)

func main() {
	servicio := web.Env("SERVICE_NAME", "worker-notificaciones")
	puerto := web.EnvInt("PORT", 8080)
	inst := web.NuevaInstancia(servicio)
	log.SetPrefix("[" + inst.ID + "] ")

	redisURL := web.Env("REDIS_URL", "redis://localhost:6379/0")
	rabbitURL := web.Env("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
	rabbitMgmtURL := web.Env("RABBITMQ_MGMT_URL", "http://guest:guest@rabbitmq:15672")
	webhookExternoURL := web.Env("WEBHOOK_EXTERNO_URL", "http://sistema-externo:8080/webhook")
	telegramMock := strings.EqualFold(web.Env("TELEGRAM_MOCK", "true"), "true")
	telegramMockURL := web.Env("TELEGRAM_MOCK_URL", "http://sistema-externo:8080/webhook/telegram")

	dedup, err := NuevoRedisDedup(redisURL)
	if err != nil {
		slog.Error("configuración Redis inválida", "instancia", inst.ID, "err", err)
		os.Exit(1)
	}

	proc := NuevoProcesador(ConfigProcesador{
		WebhookExternoURL: webhookExternoURL,
		TelegramMock:      telegramMock,
		TelegramMockURL:   telegramMockURL,
		TelegramAPIBase:   web.Env("TELEGRAM_API_URL", "https://api.telegram.org"),
		TelegramBotToken:  os.Getenv("TELEGRAM_BOT_TOKEN"),
		TelegramChatID:    os.Getenv("TELEGRAM_CHAT_ID"),
	}, dedup)

	ctx, cancelar := context.WithCancel(context.Background())
	defer cancelar()

	consumidor := NuevoConsumidor(rabbitURL, rabbitMgmtURL, inst.ID, proc)
	go consumidor.Ejecutar(ctx)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		web.JSON(w, http.StatusOK, map[string]any{
			"estado":             "ok",
			"instancia":          inst.ID,
			"rabbitmq":           consumidor.Estado(),
			"cola":               ColaNotificaciones,
			"mensajesPendientes": consumidor.MensajesPendientes(r.Context()),
		})
	})

	slog.Info("worker-notificaciones iniciado",
		"instancia", inst.ID,
		"puerto", puerto,
		"webhookExterno", webhookExternoURL,
		"telegramMock", telegramMock,
	)

	web.Ejecutar(web.NuevoServidor(puerto, inst.Middleware(mux)), func(_ context.Context) {
		cancelar()
		dedup.Cerrar()
	})
}
