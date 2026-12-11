package main

import (
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	estadoClosed   = "closed"
	estadoOpen     = "open"
	estadoHalfOpen = "half_open"

	defaultFailThreshold = 3
	defaultBaseCooldown  = 10 * time.Second
)

// estadoUpstream mantiene el estado del circuit breaker pasivo para un upstream.
type estadoUpstream struct {
	url            *url.URL
	failCount      int
	lastFailAt     time.Time
	cooldownUntil  time.Time
	cooldownActual time.Duration
	estado         string
	enPrueba       bool
}

// Balanceador reparte peticiones en round-robin atómico con circuit breaker pasivo por upstream.
type Balanceador struct {
	upstreams     []*estadoUpstream
	contador      atomic.Uint64
	mu            sync.Mutex
	failThreshold int
	baseCooldown  time.Duration
	ahora         func() time.Time
}

// NuevoBalanceador parsea una lista de URLs y crea el balanceador con circuit breaker pasivo.
func NuevoBalanceador(crudos []string) (*Balanceador, error) {
	parsed := make([]*estadoUpstream, 0, len(crudos))
	for _, raw := range crudos {
		limpio := strings.TrimSpace(raw)
		if limpio == "" {
			continue
		}
		u, err := url.Parse(limpio)
		if err != nil || u.Scheme == "" || u.Host == "" {
			return nil, fmt.Errorf("upstream inválido %q", raw)
		}
		parsed = append(parsed, &estadoUpstream{
			url:    u,
			estado: estadoClosed,
		})
	}
	return &Balanceador{
		upstreams:     parsed,
		failThreshold: defaultFailThreshold,
		baseCooldown:  defaultBaseCooldown,
		ahora:         time.Now,
	}, nil
}

// Siguiente selecciona el próximo upstream elegible (no en cooldown y no excluido) usando round-robin atómico.
// Devuelve el upstream elegido, el valor del contador y si todos los upstreams están en cooldown.
func (b *Balanceador) Siguiente(excluidos map[string]bool) (*estadoUpstream, uint64, bool) {
	n := len(b.upstreams)
	if n == 0 {
		return nil, 0, false
	}

	seq := b.contador.Add(1)
	inicio := int((seq - 1) % uint64(n))

	b.mu.Lock()
	defer b.mu.Unlock()

	ahora := b.ahora()
	todosEnCooldown := true

	for offset := 0; offset < n; offset++ {
		cand := b.upstreams[(inicio+offset)%n]
		clave := cand.url.String()

		if cand.estado == estadoClosed || cand.estado == estadoHalfOpen || !ahora.Before(cand.cooldownUntil) {
			todosEnCooldown = false
		}
		if excluidos != nil && excluidos[clave] {
			continue
		}

		promovidoAHalfOpen := false
		if cand.estado == estadoOpen && !ahora.Before(cand.cooldownUntil) && !cand.enPrueba {
			cand.estado = estadoHalfOpen
			cand.enPrueba = true
			promovidoAHalfOpen = true
			slog.Info("circuit_breaker",
				"upstream", clave,
				"estado", estadoHalfOpen,
				"failCount", cand.failCount,
			)
		}

		if cand.estado == estadoClosed || promovidoAHalfOpen {
			return cand, seq, false
		}
	}

	// Si no hay ningún upstream disponible y todos están en open/cooldown, informar 503.
	return nil, seq, todosEnCooldown
}

// RegistrarExito resetea el circuit breaker de un upstream tras una respuesta válida (2xx/3xx/4xx).
func (b *Balanceador) RegistrarExito(u *estadoUpstream) {
	if u == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	estadoAnterior := u.estado
	u.failCount = 0
	u.cooldownUntil = time.Time{}
	u.cooldownActual = 0
	u.enPrueba = false
	u.estado = estadoClosed

	if estadoAnterior != estadoClosed {
		slog.Info("circuit_breaker",
			"upstream", u.url.String(),
			"estado", estadoClosed,
			"failCount", u.failCount,
		)
	}
}

// RegistrarFallo contabiliza un error de red/timeout/5xx y abre el breaker si se alcanza el umbral.
func (b *Balanceador) RegistrarFallo(u *estadoUpstream) {
	if u == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	ahora := b.ahora()
	u.lastFailAt = ahora
	u.failCount++

	if u.estado == estadoHalfOpen {
		u.enPrueba = false
		if u.cooldownActual <= 0 {
			u.cooldownActual = b.baseCooldown
		} else {
			u.cooldownActual *= 2
		}
		u.cooldownUntil = ahora.Add(u.cooldownActual)
		u.estado = estadoOpen
		slog.Info("circuit_breaker",
			"upstream", u.url.String(),
			"estado", estadoOpen,
			"failCount", u.failCount,
			"cooldown", u.cooldownActual.String(),
		)
		return
	}

	if u.failCount >= b.failThreshold {
		u.cooldownActual = b.baseCooldown
		u.cooldownUntil = ahora.Add(u.cooldownActual)
		u.estado = estadoOpen
		slog.Info("circuit_breaker",
			"upstream", u.url.String(),
			"estado", estadoOpen,
			"failCount", u.failCount,
			"cooldown", u.cooldownActual.String(),
		)
		return
	}

	slog.Info("circuit_breaker",
		"upstream", u.url.String(),
		"estado", estadoClosed,
		"failCount", u.failCount,
	)
}

// FailCount devuelve el contador actual de fallos de un upstream (usado en pruebas).
func (b *Balanceador) FailCount(rawURL string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, u := range b.upstreams {
		if u.url.String() == rawURL {
			return u.failCount
		}
	}
	return -1
}

// SiguienteSimple realiza round-robin atómico puro sin circuit breaker (usado en upgrades WebSocket).
func (b *Balanceador) SiguienteSimple() (*url.URL, uint64) {
	n := len(b.upstreams)
	if n == 0 {
		return nil, 0
	}
	seq := b.contador.Add(1)
	idx := int((seq - 1) % uint64(n))
	return b.upstreams[idx].url, seq
}

// URLs devuelve la lista de URLs configuradas para exponer en /health.
func (b *Balanceador) URLs() []string {
	res := make([]string, 0, len(b.upstreams))
	for _, u := range b.upstreams {
		res = append(res, u.url.String())
	}
	return res
}
