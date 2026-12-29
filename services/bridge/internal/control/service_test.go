package control

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSessionGenerationAndLease(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	now := time.Now().UTC().Truncate(time.Second)
	var reports []status
	lost := make(chan struct{})
	b := controller{
		instance: "instance", sessions: make(map[string]*session), events: make(chan event, 4),
		send: func(s status) { reports = append(reports, s) },
		relay: func(ctx context.Context, _, _, _, _, _ string, ready func(<-chan struct{})) error {
			ready(ctx.Done())
			select {
			case <-lost:
				return errors.New("secret SDK error")
			case <-ctx.Done():
				return nil
			}
		},
	}
	defer func() { cancel(); b.shutdown() }()
	next := func() {
		t.Helper()
		select {
		case e := <-b.events:
			b.update(e, now)
		case <-time.After(time.Second):
			t.Fatal("missing relay event")
		}
	}
	check := func(state string, generation uint64) {
		t.Helper()
		if len(reports) != 1 {
			t.Fatalf("%d reports, want one %s", len(reports), state)
		}
		s := reports[0]
		reports = nil
		if s.State != state || s.Generation != generation || s.Observed != now || s.Instance != b.instance {
			t.Fatalf("incorrect report %+v", s)
		}
		if state == "ready" {
			if s.Until == nil || !s.Until.After(now) || s.Until.Sub(now) > 10*time.Second {
				t.Fatal("invalid ready lease")
			}
		} else if s.Until != nil {
			t.Fatal("non-ready status authorized routing")
		}
		if (s.Error != nil) != (state == "failed") || s.Error != nil && s.Error.Message == "secret SDK error" {
			t.Fatal("unsafe error")
		}
	}
	start := startCommand(t, now)
	start.rootEpoch = "1767268800"
	if _, ok := b.probe(start, now); ok {
		t.Fatal("new instance confirmed old route")
	}
	b.accept(ctx, start, now)
	check("starting", 1)
	if _, ok := b.probe(start, now); ok {
		t.Fatal("join permitted before media")
	}
	next()
	check("ready", 1)
	if s, ok := b.probe(start, now); !ok || s.Instance != b.instance || s.identity != start.identity || s.Until == nil || !s.Until.After(now) {
		t.Fatal("missing confirmation for eligible viewer")
	}
	restarted := start
	restarted.rootEpoch = "1767268810"
	if _, ok := b.probe(restarted, now); ok {
		t.Fatal("old pair confirmed a different Root process")
	}
	b.accept(ctx, restarted, now)
	if len(reports) != 0 {
		t.Fatal("replayed start for a different Root process refreshed readiness")
	}
	now = now.Add(interval)
	b.tick(now)
	check("ready", 1)
	b.accept(ctx, start, now)
	check("ready", 1)
	conflict := start
	conflict.ID = "4c18c2d0-03d2-48c6-961c-a3508a460402"
	b.accept(ctx, conflict, now)
	old := b.sessions[start.Meeting]
	stop := command{identity: conflict.identity, Operation: "stop"}
	stop.Generation = 2
	b.accept(ctx, stop, now)
	if _, ok := b.probe(start, now); ok {
		t.Fatal("join permitted during stop")
	}
	b.accept(ctx, start, now)
	b.update(event{s: old, ready: true, live: old.work}, now)
	for len(reports) == 0 {
		next()
	}
	check("stopped", 2)
	select {
	case <-old.done:
	default:
		t.Fatal("stop confirmed before media cleanup")
	}
	b.accept(ctx, stop, now)
	check("stopped", 2)
	start.Generation = 3
	start.ID = "4c18c2d0-03d2-48c6-961c-a3508a460403"
	b.accept(ctx, start, now)
	check("starting", 3)
	next()
	check("ready", 3)
	close(lost)
	next()
	check("failed", 3)
	b.tick(now.Add(interval))
	b.accept(ctx, start, now)
	check("failed", 3)
	b.tick(now.Add(maxLifetime))
	if len(b.sessions) != 0 {
		t.Fatal("expired commands retained")
	}
}

// Отзыв ready не ждёт выхода Disconnect: сообщения ready могут уже лежать
// в events, а NATS-проверка и повторный start приходят во время cleanup.
func TestSessionReadinessCannotOutliveControlPair(t *testing.T) {
	for _, applied := range []bool{false, true} {
		name := "queued"
		if applied {
			name = "applied"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			live, fail := context.WithCancel(ctx)
			cleanup := make(chan struct{})
			cleaning := make(chan struct{})
			instances := make(chan string, 1)
			now := time.Now().UTC().Truncate(time.Second)
			var reports []status
			b := controller{
				instance: "56eab408-5b9d-4c75-9bab-0a6caf1c9406",
				sessions: make(map[string]*session), events: make(chan event, 4),
				send: func(s status) { reports = append(reports, s) },
				relay: func(ctx context.Context, _, _, _, _, instance string, ready func(<-chan struct{})) error {
					instances <- instance
					ready(live.Done())
					<-live.Done()
					close(cleaning)
					<-cleanup
					return errors.New("private transport error")
				},
			}
			defer func() { fail(); close(cleanup); cancel(); b.shutdown() }()
			start := startCommand(t, now)
			b.accept(ctx, start, now)
			select {
			case instance := <-instances:
				if instance != b.instance {
					t.Fatalf("wrong instance %q", instance)
				}
			case <-time.After(time.Second):
				t.Fatal("relay was not started")
			}
			var ready event
			select {
			case ready = <-b.events:
			case <-time.After(time.Second):
				t.Fatal("missing ready")
			}
			reports = nil
			if applied {
				b.update(ready, now)
				if _, ok := b.probe(start, now); !ok {
					t.Fatal("live pair did not authorize probe")
				}
				reports = nil
			}
			fail()
			<-cleaning
			select {
			case <-ready.s.done:
				t.Fatal("test did not hold cleanup")
			default:
			}
			if !applied {
				b.update(ready, now)
			}
			if _, ok := b.probe(start, now); ok {
				t.Fatal("failed pair authorized probe during cleanup")
			}
			b.tick(now)
			b.accept(ctx, start, now)
			b.update(ready, now)
			for _, report := range reports {
				if report.State == "ready" || report.Until != nil {
					t.Fatalf("revived dead pair: %+v", report)
				}
			}
		})
	}
}

func TestSessionReplacementWaitsForPreviousCleanup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	now := time.Now().UTC().Truncate(time.Second)
	cleanup := make(chan struct{})
	cleaned := make(chan struct{})
	cleaning := make(chan struct{})
	started := make(chan bool, 2)
	first := true // Только relay: второй вызов допускается после выхода первого.
	b := controller{
		instance: "56eab408-5b9d-4c75-9bab-0a6caf1c9406",
		sessions: make(map[string]*session), events: make(chan event, 8),
		send: func(status) {},
		relay: func(ctx context.Context, _, _, _, _, _ string, ready func(<-chan struct{})) error {
			if first {
				first = false
				started <- true
				ready(ctx.Done())
				<-ctx.Done()
				close(cleaning)
				<-cleanup
				close(cleaned)
			} else {
				select {
				case <-cleaned:
					started <- true
				default:
					started <- false
				}
				ready(ctx.Done())
				<-ctx.Done()
			}
			return nil
		},
	}
	defer func() {
		select {
		case <-cleanup:
		default:
			close(cleanup)
		}
		cancel()
		b.shutdown()
	}()
	start := startCommand(t, now)
	b.accept(ctx, start, now)
	<-started
	old := b.sessions[start.Meeting]
	next := start
	next.Generation++
	next.ID = "4c18c2d0-03d2-48c6-961c-a3508a460403"
	b.accept(ctx, next, now)
	<-cleaning
	b.update(event{s: old, ready: true, live: old.work}, now)
	if b.sessions[start.Meeting] == old {
		t.Fatal("old registration replaced new pair")
	}
	close(cleanup)
	select {
	case ordered := <-started:
		if !ordered {
			t.Fatal("new pair joined before old pair cleanup")
		}
	case <-time.After(time.Second):
		t.Fatal("replacement pair did not start")
	}
}
