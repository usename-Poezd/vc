package agent

import (
	"context"
	"errors"
	"net/http"
	"time"
)

// Измерение хранит сырые счётчики; дельты рассчитываются в общем окне планировщика.
type measurement struct {
	at      time.Time
	metrics livekitMetrics
	tx      map[string]float64
	cpu     *float64
}

func sampleLoop(ctx context.Context, c Config, output chan<- measurement) {
	client := httpClient(800 * time.Millisecond)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	var cpu cpuSampler
	for {
		metrics, err := scrape(ctx, client, c.MetricsURL)
		if err != nil {
			// Потеря источника сбрасывает базу дельт, но не определяет здоровье SFU.
			metrics = livekitMetrics{}
		}

		tx := metrics.bytes
		if c.NICSource == "host" {
			tx, _ = readNIC(c.NICInterface)
		}

		result := measurement{at: time.Now(), metrics: metrics, tx: tx, cpu: cpu.observe(readCPU())}
		select {
		case output <- result:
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

func scrape(ctx context.Context, client *http.Client, address string) (livekitMetrics, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return livekitMetrics{}, errors.New("invalid metrics request")
	}
	req.Header.Set("Accept", "text/plain; version=0.0.4")

	res, err := client.Do(req)
	if err != nil {
		return livekitMetrics{}, errors.New("metrics request failed")
	}
	defer res.Body.Close()

	if res.StatusCode != http.StatusOK {
		return livekitMetrics{}, errors.New("metrics endpoint returned non-200 status")
	}

	return parseMetrics(res.Body)
}

// Перенаправление не должно подменять проверяемый endpoint страницей с ответом 200.
func httpClient(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}
