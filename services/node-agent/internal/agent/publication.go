package agent

import (
	"context"
	"log/slog"
	"time"
)

const publishTimeout = 750 * time.Millisecond
const shutdownTimeout = 3 * time.Second

// Publisher должен соблюдать отмену контекста; вызовы выполняются последовательно.
type Publisher interface {
	Publish(context.Context, Snapshot) error
	Close()
}

func requestPublication(requests chan<- struct{}) {
	select {
	case requests <- struct{}{}:
	default:
	}
}

// В очередь попадают только сигналы, а не готовые снимки. Медленная публикация
// не задерживает сбор метрик, проверку здоровья и периодические сигналы.
func publicationLoop(ctx context.Context, requests <-chan struct{}, current func() Snapshot, publisher Publisher, logger *slog.Logger) {
	for {
		select {
		case <-ctx.Done():
			return

		case <-requests:
			if ctx.Err() != nil {
				return
			}

			snapshot := current()
			attempt, cancel := context.WithTimeout(ctx, publishTimeout)
			err := publisher.Publish(attempt, snapshot)
			cancel()

			if err != nil && ctx.Err() == nil {
				logger.Warn("node snapshot not acknowledged")
			}
		}
	}
}

// Вызывается после остановки рабочих циклов, чтобы draining был последней публикацией.
// Отдельный контекст оставляет ограниченное время на неё после отмены основного.
func finalPublication(final Snapshot, publisher Publisher, logger *slog.Logger) {
	final.Status = "draining"
	final.UpdatedAt = time.Now().UTC()

	deadline, stop := context.WithTimeout(context.Background(), shutdownTimeout)
	err := publisher.Publish(deadline, final)
	stop()

	if err != nil {
		logger.Warn("final draining snapshot not acknowledged; node expires by TTL")
	}
}
