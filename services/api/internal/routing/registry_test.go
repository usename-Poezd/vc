package routing

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type testWatcher struct {
	updates chan jetstream.KeyValueEntry
	once    sync.Once
}

func (w *testWatcher) Updates() <-chan jetstream.KeyValueEntry { return w.updates }
func (w *testWatcher) Stop() error                             { w.once.Do(func() { close(w.updates) }); return nil }

type watchingKV struct {
	jetstream.KeyValue
	requested chan struct{}
	next      chan jetstream.KeyWatcher
}

func (s *watchingKV) Watch(ctx context.Context, pattern string, _ ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	if pattern != "nodes.*" {
		return nil, errUnavailable
	}

	select {
	case s.requested <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	select {
	case w := <-s.next:
		return w, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func sendUpdate(t *testing.T, w *testWatcher, entry jetstream.KeyValueEntry) {
	t.Helper()

	select {
	case w.updates <- entry:
	case <-time.After(3 * time.Second):
		t.Fatal("watch did not consume update")
	}
}

func await(t *testing.T, ch <-chan struct{}) {
	t.Helper()

	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("watch did not reach synchronization point")
	}
}

func TestWatchReconnectReplacesSnapshotAndInvalidatesReady(t *testing.T) {
	r, _ := newTestRouter()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r.ctx = ctx

	var epoch atomic.Uint64
	r.reconnects = epoch.Load
	backend := &watchingKV{requested: make(chan struct{}), next: make(chan jetstream.KeyWatcher)}
	r.nodesKV = backend

	initial := &testWatcher{updates: make(chan jetstream.KeyValueEntry)}
	events := make(chan nats.Status)
	ready := make(chan struct{})
	done := make(chan struct{})
	go func() { defer close(done); r.watch(initial, events, ready) }()

	n := healthy("origin-a", "origin", 0)
	sendUpdate(t, initial, testEntry{key: "nodes.origin-a", data: marshal(t, n.snapshot), rev: 9, created: testNow})

	// Частичный начальный снимок не должен быть виден до маркера nil.
	r.mu.RLock()
	_, visible := r.nodes[n.ID]
	r.mu.RUnlock()
	if visible {
		t.Fatal("partial snapshot leaked")
	}

	sendUpdate(t, initial, nil)
	await(t, ready)

	r.mu.Lock()
	r.statuses["meeting/edge-a"] = statusRecord{bridgeStatus: confirmation(readyEdge("edge-a", "origin-a"))}
	r.mu.Unlock()

	epoch.Store(1)
	select {
	case events <- nats.CONNECTED:
	case <-time.After(3 * time.Second):
		t.Fatal("connection event blocked")
	}

	await(t, backend.requested)
	r.mu.RLock()
	synced := r.synced
	statusCount := len(r.statuses)
	r.mu.RUnlock()

	if synced || statusCount != 0 {
		t.Fatal("reconnect retained readiness")
	}

	next := &testWatcher{updates: make(chan jetstream.KeyValueEntry)}
	select {
	case backend.next <- next:
	case <-time.After(3 * time.Second):
		t.Fatal("replacement Watch blocked")
	}

	replacement := healthy("origin-b", "origin", 0)
	sendUpdate(t, next, testEntry{key: "nodes.origin-b", data: marshal(t, replacement.snapshot), rev: 10, created: testNow})
	sendUpdate(t, next, nil)

	// Следующая запись служит барьером: маркер nil обработан раньше неё.
	sendUpdate(t, next, testEntry{key: "nodes.origin-b", data: marshal(t, replacement.snapshot), rev: 10, created: testNow})

	r.mu.RLock()
	_, oldExists := r.nodes["origin-a"]
	_, newExists := r.nodes["origin-b"]
	synced = r.synced
	observedEpoch := r.epoch
	r.mu.RUnlock()

	if oldExists || !newExists || !synced || observedEpoch != 1 {
		t.Fatal("reconnect augmented rather than replaced snapshot")
	}

	cancel()
	await(t, done)
}

func TestWatchClosureReopensFullSnapshot(t *testing.T) {
	r, _ := newTestRouter()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r.ctx = ctx

	backend := &watchingKV{requested: make(chan struct{}), next: make(chan jetstream.KeyWatcher)}
	r.nodesKV = backend

	initial := &testWatcher{updates: make(chan jetstream.KeyValueEntry)}
	events := make(chan nats.Status)
	ready := make(chan struct{})
	done := make(chan struct{})
	go func() { defer close(done); r.watch(initial, events, ready) }()

	sendUpdate(t, initial, nil)
	await(t, ready)

	_ = initial.Stop()
	await(t, backend.requested)

	next := &testWatcher{updates: make(chan jetstream.KeyValueEntry)}
	select {
	case backend.next <- next:
	case <-time.After(3 * time.Second):
		t.Fatal("replacement Watch blocked")
	}

	n := healthy("origin-a", "origin", 0)
	sendUpdate(t, next, testEntry{key: "nodes.origin-a", data: marshal(t, n.snapshot), rev: 1, created: testNow})
	sendUpdate(t, next, nil)
	sendUpdate(t, next, testEntry{key: "nodes.origin-a", data: marshal(t, n.snapshot), rev: 1, created: testNow})

	r.mu.RLock()
	_, exists := r.nodes[n.ID]
	r.mu.RUnlock()
	if !exists {
		t.Fatal("watch failure did not restore nodes")
	}

	cancel()
	await(t, done)
}

func TestRegistryRevisionsAndMalformedReplacement(t *testing.T) {
	r, _ := newTestRouter()
	n := healthy("origin-a", "origin", 0)
	entry := testEntry{key: "nodes.origin-a", data: marshal(t, n.snapshot), rev: 2, created: testNow}
	r.applyNode(r.nodes, r.revisions, entry)

	for _, operation := range []jetstream.KeyValueOp{jetstream.KeyValueDelete, jetstream.KeyValuePurge} {
		entry.rev++
		entry.op = operation
		r.applyNode(r.nodes, r.revisions, entry)
		if len(r.nodes) != 0 {
			t.Fatal("deletion retained node")
		}

		old := entry
		old.rev--
		old.op = jetstream.KeyValuePut
		r.applyNode(r.nodes, r.revisions, old)
		if len(r.nodes) != 0 {
			t.Fatal("old Put resurrected tombstone")
		}
	}

	entry.rev++
	entry.op = jetstream.KeyValuePut
	r.applyNode(r.nodes, r.revisions, entry)

	entry.rev++
	entry.data = []byte(`{}`)
	r.applyNode(r.nodes, r.revisions, entry)
	if len(r.nodes) != 0 {
		t.Fatal("malformed newer metrics retained old healthy snapshot")
	}
}
