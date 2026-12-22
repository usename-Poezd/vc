package routing

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestBridgeStatusCASFailureAndRestart(t *testing.T) {
	r, store := newTestRouter()
	r.nodes["origin-a"] = healthy("origin-a", "origin", 70)
	r.nodes["edge-a"] = healthy("edge-a", "edge", 0)

	v := initialRoute()
	v.Edges = []edge{readyEdge("edge-a", "origin-a")}
	install(t, r, store, v)

	s := confirmation(v.Edges[0])
	s.Instance = otherInstance
	s.Observed = stamp(testNow)
	s.State = "starting"
	s.Until = ""

	store.getErr = errors.New("dependency unavailable")
	if err := r.applyStatus(context.Background(), s, 0); err == nil {
		t.Fatal("lost route read failure")
	}

	store.getErr = nil
	gotBeforeWrite, errBeforeWrite := r.Select(context.Background(), "meeting", false)
	if errBeforeWrite != nil || gotBeforeWrite.ID != "origin-a" {
		t.Fatal("route read failure retained old bridge ready")
	}

	store.updateErr = errors.New("dependency unavailable")
	if err := r.applyStatus(context.Background(), s, 0); err == nil {
		t.Fatal("lost persistence failure")
	}

	got, err := r.Select(context.Background(), "meeting", false)
	if err != nil || got.ID != "origin-a" {
		t.Fatalf("old ready survived restart: %+v %v", got, err)
	}

	store.updateErr = nil
	store.conflicts = 1
	if err := r.applyStatus(context.Background(), s, 0); err != nil {
		t.Fatal(err)
	}

	persisted, err := parseRoute(store.data, "meeting", r.roles)
	if err != nil || persisted.Edges[0].State != "starting" || persisted.Edges[0].Instance != otherInstance {
		t.Fatal("restart not CAS-persisted")
	}

	old := confirmation(v.Edges[0])
	if err := r.applyStatus(context.Background(), old, 0); err == nil {
		t.Fatal("old instance restored readiness")
	}

	// Имитируем следующее реальное обновление без ожидания по таймеру.
	r.now = func() time.Time { return testNow.Add(time.Nanosecond) }
	s.Observed = stamp(r.now())
	s.State = "ready"
	s.Until = stamp(testNow.Add(9 * time.Second))
	if err := r.applyStatus(context.Background(), s, 0); err != nil {
		t.Fatal(err)
	}

	got, err = r.Select(context.Background(), "meeting", false)
	if err != nil || got.ID != "edge-a" {
		t.Fatalf("new instance not ready: %+v %v", got, err)
	}

	r.reconnects = func() uint64 { return 1 }
	if _, err := r.Select(context.Background(), "meeting", false); err == nil {
		t.Fatal("reconnect trusted old registry epoch")
	}

	r.epoch = 1
	got, err = r.Select(context.Background(), "meeting", false)
	if err != nil || got.ID != "origin-a" {
		t.Fatalf("reconnect reused persisted ready: %+v %v", got, err)
	}
}

func TestBridgeStatusCannotCreateOrChangeGeneration(t *testing.T) {
	r, store := newTestRouter()
	v := initialRoute()
	install(t, r, store, v)

	s := confirmation(readyEdge("edge-a", "origin-a"))
	if err := r.applyStatus(context.Background(), s, 0); err == nil {
		t.Fatal("status created an edge")
	}

	v.Edges = []edge{readyEdge("edge-a", "origin-a")}
	install(t, r, store, v)
	s.Generation++
	if err := r.applyStatus(context.Background(), s, 0); err == nil {
		t.Fatal("status advanced command generation")
	}
}
