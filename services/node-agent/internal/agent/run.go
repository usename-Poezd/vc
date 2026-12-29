package agent

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

func sameProcess(a, b *float64) bool {
	return a != nil && b != nil && *a == *b
}

// Run управляет наблюдением и публикацией до отмены контекста.
// Перед финальным снимком дожидается рабочих циклов; сбои зависимостей их не останавливают.
func Run(ctx context.Context, c Config, publisher Publisher, logger *slog.Logger) {
	defer publisher.Close()

	workers, cancel := context.WithCancel(ctx)
	measurements := make(chan measurement, 1)
	health := make(chan bool, 1)
	requests := make(chan struct{}, 1)
	store := &snapshotStore{value: initialSnapshot(c)}

	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); sampleLoop(workers, c, measurements) }()
	go func() { defer wg.Done(); healthLoop(workers, c, health) }()
	go func() { defer wg.Done(); publicationLoop(workers, requests, store.get, publisher, logger) }()

	heartbeat := time.NewTicker(2 * time.Second)
	defer heartbeat.Stop()

	bandwidth := counterWindow{duration: c.Window}
	loss := counterWindow{duration: c.Window}
	var status healthState

	for {
		select {
		case <-ctx.Done():
			cancel()
			wg.Wait()
			finalPublication(store.get(), publisher, logger)
			return

		case m := <-measurements:
			snapshot := store.get()
			if !sameProcess(snapshot.SFUStartedAt, m.metrics.startedAt) {
				bandwidth.reset()
				loss.reset()
			}
			snapshot.SFUStartedAt = m.metrics.startedAt
			snapshot.ActiveRooms = m.metrics.rooms
			snapshot.ActiveParticipants = m.metrics.participants
			snapshot.PublishedTracks = m.metrics.tracks
			snapshot.CPUPercent = m.cpu

			snapshot.UplinkUsedMbps, snapshot.UplinkAvailMbps = uplink(&bandwidth, m.at, m.tx, c.UplinkCapMbps)
			snapshot.PacketLossPercent = packetLoss(&loss, m.at, m.metrics.loss)

			snapshot.UpdatedAt = m.at.UTC()
			store.set(snapshot)

		case ok := <-health:
			changed := status.observe(ok)
			snapshot := store.get()
			snapshot.SFUHealthy = status.healthy

			if status.healthy {
				snapshot.Status = "online"
			} else {
				snapshot.Status = "unhealthy"
			}

			snapshot.UpdatedAt = time.Now().UTC()
			store.set(snapshot)

			if changed {
				requestPublication(requests)
			}

		case <-heartbeat.C:
			requestPublication(requests)
		}
	}
}
