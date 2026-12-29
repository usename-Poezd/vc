package routing

import (
	"context"
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

var testNow = time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)

const commandID = "12345678-1234-1234-1234-123456789abc"
const instanceID = "abcdef01-1234-1234-1234-123456789abc"
const otherInstance = "abcdef02-1234-1234-1234-123456789abc"
const testSFUStarted = 1_798_000_000.0

func ptr[T any](v T) *T        { return &v }
func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

func marshal(t *testing.T, v any) []byte {
	t.Helper()

	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}

	return b
}

func healthy(id string, used float64) nodeRecord {
	return nodeRecord{snapshot: snapshot{ID: id, Status: "online", Healthy: true, Started: ptr(testSFUStarted), Source: "host", Capacity: 100, Used: ptr(used), Available: ptr(math.Max(0, 100-used)), Updated: stamp(testNow)}, created: testNow}
}

func testResources() map[string]Resource {
	resources := make(map[string]Resource)
	for _, id := range []string{"origin-a", "origin-b", "edge-a", "edge-b", "edge-c"} {
		resources[id] = Resource{ID: id, SignalingURL: "ws://" + id + ":7880", ManagementURL: "http://" + id + ":7980",
			ManagementToken: "test-control-token-at-least-32-bytes", Recorder: id == "origin-a"}
	}
	return resources
}

func newTestRouter() (*Router, *memoryStore) {
	store := &memoryStore{}
	r := &Router{ctx: context.Background(), resources: testResources(), routes: store, now: func() time.Time { return testNow }, connected: func() bool { return true }, reconnects: func() uint64 { return 0 }, synced: true, nodes: map[string]nodeRecord{}, revisions: map[string]uint64{}, statuses: map[string]statusRecord{}}
	r.probe = func(_ context.Context, v route, e edge) (bridgeStatus, error) {
		s := confirmation(e)
		s.Meeting = v.Meeting
		return s, nil
	}
	return r, store
}

func initialRoute() route {
	return route{Version: 1, Meeting: "meeting", Root: "origin-a", RootStarted: testSFUStarted, Edges: []edge{}, Updated: stamp(testNow)}
}

func readyEdge(id, upstream string) edge {
	return edge{Node: id, Upstream: upstream, Generation: 1, Command: commandID, State: "ready", Instance: instanceID, Observed: stamp(testNow.Add(-time.Second)), Until: stamp(testNow.Add(9 * time.Second))}
}

func confirmation(e edge) bridgeStatus {
	return bridgeStatus{Version: 1, Command: e.Command, Meeting: "meeting", Node: e.Node, Generation: e.Generation, Instance: e.Instance, State: e.State, Observed: e.Observed, Until: e.Until}
}

func install(t *testing.T, r *Router, store *memoryStore, v route) {
	t.Helper()

	store.data = marshal(t, v)
	store.revision++

	for _, e := range v.Edges {
		s := confirmation(e)
		s.Meeting = v.Meeting
		r.statuses[statusKey(v.Meeting, e.Node)] = statusRecord{bridgeStatus: s}
	}
}

type memoryStore struct {
	data      []byte
	revision  uint64
	conflicts int
	updateErr error
	getErr    error
	onCreate  func()
}

func (s *memoryStore) Get(_ context.Context, key string) (jetstream.KeyValueEntry, error) {
	if s.getErr != nil {
		return nil, s.getErr
	}
	if s.data == nil {
		return nil, jetstream.ErrKeyNotFound
	}

	return testEntry{key: key, data: s.data, rev: s.revision, created: testNow}, nil
}

func (s *memoryStore) Create(_ context.Context, _ string, data []byte, _ ...jetstream.KVCreateOpt) (uint64, error) {
	if s.onCreate != nil {
		fn := s.onCreate
		s.onCreate = nil
		fn()
	}

	if s.data != nil {
		return 0, jetstream.ErrKeyExists
	}

	s.data = data
	s.revision++
	return s.revision, nil
}

func (s *memoryStore) Update(_ context.Context, _ string, data []byte, rev uint64) (uint64, error) {
	if s.conflicts > 0 {
		s.conflicts--
		s.revision++
		return 0, jetstream.ErrKeyExists
	}

	if s.updateErr != nil {
		return 0, s.updateErr
	}
	if rev != s.revision {
		return 0, jetstream.ErrKeyExists
	}

	s.data = data
	s.revision++
	return s.revision, nil
}

type testEntry struct {
	key     string
	data    []byte
	rev     uint64
	created time.Time
	op      jetstream.KeyValueOp
}

func (e testEntry) Bucket() string                  { return "nodes" }
func (e testEntry) Key() string                     { return e.key }
func (e testEntry) Value() []byte                   { return e.data }
func (e testEntry) Revision() uint64                { return e.rev }
func (e testEntry) Created() time.Time              { return e.created }
func (e testEntry) Delta() uint64                   { return 0 }
func (e testEntry) Operation() jetstream.KeyValueOp { return e.op }
