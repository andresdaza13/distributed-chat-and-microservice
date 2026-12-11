package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"
)

const ttlCacheSala = 30 * time.Second

// InfoSala contiene los metadatos autoritativos de una sala obtenidos desde ms-salas.
type InfoSala struct {
	Nombre             string
	NotificacionActiva bool
}

// ProveedorSalas permite consultar (con caché) la configuración real de una sala.
type ProveedorSalas interface {
	ObtenerSala(ctx context.Context, salaID string) (InfoSala, error)
}

type entradaSalaCache struct {
	info   InfoSala
	expira time.Time
}

// ClienteSalasHTTP consulta GET /api/salas/{id} en ms-salas con timeout de 2s y caché de 30s.
type ClienteSalasHTTP struct {
	baseURL string
	httpCli *http.Client
	ttl     time.Duration
	ahora   func() time.Time

	mu    sync.RWMutex
	cache map[string]entradaSalaCache
}

// NuevoClienteSalasHTTP construye el cliente HTTP con timeout 2s y caché TTL 30s.
func NuevoClienteSalasHTTP(baseURL string) *ClienteSalasHTTP {
	return &ClienteSalasHTTP{
		baseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		httpCli: &http.Client{Timeout: 2 * time.Second},
		ttl:     ttlCacheSala,
		ahora:   time.Now,
		cache:   make(map[string]entradaSalaCache),
	}
}

// ObtenerSala devuelve InfoSala desde caché (30s) o consultando ms-salas.
// Si ms-salas falla o no responde 200, retorna InfoSala{NotificacionActiva: false} (fail-safe) y el error.
func (c *ClienteSalasHTTP) ObtenerSala(ctx context.Context, salaID string) (InfoSala, error) {
	salaID = strings.TrimSpace(salaID)
	if salaID == "" || c.baseURL == "" {
		return InfoSala{}, fmt.Errorf("salaID o baseURL vacío")
	}

	ahora := c.ahora()
	c.mu.RLock()
	entrada, ok := c.cache[salaID]
	c.mu.RUnlock()
	if ok && ahora.Before(entrada.expira) {
		return entrada.info, nil
	}

	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	endpoint := c.baseURL + "/api/salas/" + salaID
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		slog.Warn("error construyendo consulta a ms-salas; fail-safe notificacion_activa=false", "sala", salaID, "err", err)
		return InfoSala{NotificacionActiva: false}, err
	}

	resp, err := c.httpCli.Do(req)
	if err != nil {
		slog.Warn("ms-salas no respondió; fail-safe notificacion_activa=false", "sala", salaID, "err", err)
		return InfoSala{NotificacionActiva: false}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("ms-salas devolvió HTTP %d", resp.StatusCode)
		slog.Warn("consulta a ms-salas fallida; fail-safe notificacion_activa=false", "sala", salaID, "status", resp.StatusCode)
		return InfoSala{NotificacionActiva: false}, err
	}

	var dto struct {
		Nombre             string `json:"nombre"`
		NotificacionActiva bool   `json:"notificacion_activa"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&dto); err != nil {
		slog.Warn("respuesta JSON inválida desde ms-salas; fail-safe notificacion_activa=false", "sala", salaID, "err", err)
		return InfoSala{NotificacionActiva: false}, err
	}

	info := InfoSala{
		Nombre:             dto.Nombre,
		NotificacionActiva: dto.NotificacionActiva,
	}

	c.mu.Lock()
	c.cache[salaID] = entradaSalaCache{
		info:   info,
		expira: c.ahora().Add(c.ttl),
	}
	c.mu.Unlock()

	return info, nil
}
