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
		relay: func(ctx context.Context, _, _, _, _ string, ready func()) error {
			ready()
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
	b.update(event{old, true}, now)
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
