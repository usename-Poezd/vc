package agent

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"
)

type controlledPublisher struct {
	calls   chan Snapshot
	release chan struct{}
	closed  chan struct{}
}

func (p *controlledPublisher) Publish(ctx context.Context, snapshot Snapshot) error {
	select {
	case p.calls <- snapshot:
	case <-ctx.Done():
		return ctx.Err()
	}

	if p.release == nil {
		return nil
	}

	select {
	case <-p.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *controlledPublisher) Close() { close(p.closed) }

func receiveSnapshot(t *testing.T, channel <-chan Snapshot) Snapshot {
	t.Helper()

	select {
	case snapshot := <-channel:
		return snapshot
	case <-time.After(2 * time.Second):
		t.Fatal("publisher did not receive snapshot")
		return Snapshot{}
	}
}

func TestSlowPublisherCoalescesWakeupsAndReadsCurrentSnapshot(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	publisher := &controlledPublisher{calls: make(chan Snapshot), release: make(chan struct{}, 1), closed: make(chan struct{})}
	store := &snapshotStore{value: Snapshot{Status: "online"}}
	requests := make(chan struct{}, 1)
	done := make(chan struct{})

	go func() {
		defer close(done)
		publicationLoop(ctx, requests, store.get, publisher, slog.New(slog.NewTextHandler(io.Discard, nil)))
	}()

	requestPublication(requests)
	if got := receiveSnapshot(t, publisher.calls); got.Status != "online" {
		t.Fatal("wrong initial snapshot")
	}

	// Заблокированный транспорт не задерживает обновление статуса и сигналы публикации.
	// Промежуточные измерения не накапливаются в очереди.
	store.set(Snapshot{Status: "unhealthy"})
	requestPublication(requests)

	store.set(Snapshot{Status: "online", SFUHealthy: true})
	requestPublication(requests)

	publisher.release <- struct{}{}

	got := receiveSnapshot(t, publisher.calls)
	if got.Status != "online" || !got.SFUHealthy {
		t.Fatal("publisher replayed superseded measurement")
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("publisher did not honor cancellation")
	}
}

func TestCanceledAgentPublishesOnlyFinalDrainingAndClosesPublisher(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	publisher := &controlledPublisher{calls: make(chan Snapshot, 1), closed: make(chan struct{})}
	config := Config{NodeID: "edge-1", Role: "edge", NICSource: "livekit_metrics", UplinkCapMbps: 100, Window: 6 * time.Second, HealthURL: "http://127.0.0.1:1/", MetricsURL: "http://127.0.0.1:1/metrics"}

	Run(ctx, config, publisher, slog.New(slog.NewTextHandler(io.Discard, nil)))

	got := receiveSnapshot(t, publisher.calls)
	if got.Status != "draining" || got.NodeID != "edge-1" || got.UpdatedAt.IsZero() {
		t.Fatal("shutdown did not publish final draining snapshot")
	}

	select {
	case <-publisher.closed:
	default:
		t.Fatal("publisher left open after shutdown")
	}

	select {
	case <-publisher.calls:
		t.Fatal("ordinary snapshot published after cancellation")
	default:
	}
}

type cancellationPublisher struct {
	once    sync.Once
	started chan struct{}
}

func (p *cancellationPublisher) Publish(ctx context.Context, _ Snapshot) error {
	p.once.Do(func() { close(p.started) })

	<-ctx.Done()

	return ctx.Err()
}

func (*cancellationPublisher) Close() {}

func TestNATSWaitDoesNotBlockCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	publisher := &cancellationPublisher{started: make(chan struct{})}
	requests := make(chan struct{}, 1)
	done := make(chan struct{})

	go func() {
		defer close(done)
		publicationLoop(ctx, requests, func() Snapshot { return Snapshot{} }, publisher, slog.New(slog.NewTextHandler(io.Discard, nil)))
	}()

	requestPublication(requests)
	select {
	case <-publisher.started:
	case <-time.After(2 * time.Second):
		t.Fatal("publish did not start")
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("NATS wait blocked agent cancellation")
	}
}
