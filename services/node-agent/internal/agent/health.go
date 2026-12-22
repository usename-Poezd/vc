package agent

import (
	"context"
	"net/http"
	"time"
)

func healthLoop(ctx context.Context, c Config, output chan<- bool) {
	client := httpClient(500 * time.Millisecond)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		ok := healthCheck(ctx, client, c.HealthURL)
		select {
		case output <- ok:
		case <-ctx.Done():
			return
		}

		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

func healthCheck(ctx context.Context, client *http.Client, address string) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return false
	}

	res, err := client.Do(req)
	if err != nil {
		return false
	}
	defer res.Body.Close()

	return res.StatusCode == http.StatusOK
}

// Два сбоя подряд меняют статус на нездоровый; успешная проверка восстанавливает сразу.
type healthState struct {
	healthy  bool
	failures int
}

func (h *healthState) observe(ok bool) bool {
	previous := h.healthy

	if ok {
		h.healthy = true
		h.failures = 0
	} else {
		if h.failures < 2 {
			h.failures++
		}
		if h.failures >= 2 {
			h.healthy = false
		}
	}

	return previous != h.healthy
}
