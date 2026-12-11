package web

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

const (
	HeaderInstancia = "X-Instance"
	HeaderGateway   = "X-Gateway"
)

// ErrorDTO representa el formato estándar de error HTTP definido en CONTRATOS.md.
type ErrorDTO struct {
	Error     string `json:"error"`
	Mensaje   string `json:"mensaje"`
	Instancia string `json:"instancia,omitempty"`
	Timestamp string `json:"timestamp"`
}

// JSON escribe v como JSON con el código de estado indicado.
func JSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if v != nil {
		_ = json.NewEncoder(w).Encode(v)
	}
}

// Error escribe un error con el formato estándar de CONTRATOS.md.
func Error(w http.ResponseWriter, status int, codigo, mensaje, instancia string) {
	JSON(w, status, ErrorDTO{
		Error:     codigo,
		Mensaje:   mensaje,
		Instancia: instancia,
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
	})
}

// LeerJSON lee un cuerpo JSON (máx. 1 MB) rechazando campos desconocidos.
func LeerJSON(r *http.Request, v any) error {
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("cuerpo JSON inválido: %w", err)
	}
	return nil
}

// Env devuelve la variable de entorno o un valor por defecto.
func Env(clave, porDefecto string) string {
	if v := os.Getenv(clave); v != "" {
		return v
	}
	return porDefecto
}

// EnvInt devuelve la variable de entorno como entero o un valor por defecto.
func EnvInt(clave string, porDefecto int) int {
	if v, err := strconv.Atoi(os.Getenv(clave)); err == nil {
		return v
	}
	return porDefecto
}

// NuevoServidor crea un servidor HTTP con tiempos límite razonables.
func NuevoServidor(puerto int, h http.Handler) *http.Server {
	return &http.Server{
		Addr:              ":" + strconv.Itoa(puerto),
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
}

// Ejecutar arranca el servidor y espera SIGINT/SIGTERM para un apagado ordenado.
func Ejecutar(srv *http.Server, alApagar func(context.Context)) {
	errCh := make(chan error, 1)
	go func() {
		log.Printf("escuchando en %s", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-errCh:
		log.Fatalf("error del servidor: %v", err)
	case s := <-sig:
		log.Printf("señal %v recibida, apagando", s)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if alApagar != nil {
		alApagar(ctx)
	}
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("apagado forzado: %v", err)
	}
}
