package main

import (
	"log"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"unichat/shared/web"
)

func main() {
	servicio := web.Env("SERVICE_NAME", "api-gateway")
	puerto := web.EnvInt("PORT", 8080)
	inst := web.NuevaInstancia(servicio)
	log.SetPrefix("[" + inst.ID + "] ")

	cfg := Config{
		Instancia: inst.ID,
		Usuarios:  dividirLista(web.Env("USUARIOS_UPSTREAMS", "http://ms-usuarios:8081,http://ms-usuarios-2:8081")),
		Salas:     web.Env("SALAS_UPSTREAM", "http://ms-salas:8082"),
		Historial: web.Env("HISTORIAL_UPSTREAM", "http://ms-historial:8083"),
		Chat:      dividirLista(os.Getenv("CHAT_UPSTREAMS")),
	}

	gw, err := NuevoGateway(cfg)
	if err != nil {
		slog.Error("configuración inválida del api-gateway", "instancia", inst.ID, "err", err)
		os.Exit(1)
	}

	slog.Info("api-gateway iniciado",
		"instancia", inst.ID,
		"puerto", puerto,
		"usuarios", cfg.Usuarios,
		"salas", cfg.Salas,
		"historial", cfg.Historial,
		"chat", cfg.Chat,
	)

	// Sin ReadTimeout/WriteTimeout globales para no cerrar túneles WebSocket en /ws.
	// Las peticiones HTTP a microservicios mantienen timeout de 5s en el http.Transport del gateway.
	srv := &http.Server{
		Addr:              ":" + strconv.Itoa(puerto),
		Handler:           gw,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	web.Ejecutar(srv, nil)
}

func dividirLista(valor string) []string {
	if strings.TrimSpace(valor) == "" {
		return nil
	}
	partes := strings.Split(valor, ",")
	res := make([]string, 0, len(partes))
	for _, p := range partes {
		if limpio := strings.TrimSpace(p); limpio != "" {
			res = append(res, limpio)
		}
	}
	return res
}
