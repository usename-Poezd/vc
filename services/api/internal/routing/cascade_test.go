package routing

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func testBridgeController(t *testing.T, r *Router) (*BridgeController, *[]bridgeCommand) {
	t.Helper()
	var sent []bridgeCommand
	c := &BridgeController{router: r, stopping: map[string]bool{},
		sign: func(node, meeting, edge, origin, command string, rootStartedAt float64, now time.Time) (string, error) {
			if origin == "" || command == "" || rootStartedAt != testSFUStarted {
				t.Fatal("unbound bridge token")
			}
			return fmt.Sprintf("jwt:%s:%s:%s:%d", node, meeting, edge, now.Unix()), nil
		},
		publish: func(_ context.Context, subject string, data []byte) error {
			var cmd bridgeCommand
			if err := json.Unmarshal(data, &cmd); err != nil {
				return err
			}
			if subject != "bridge."+cmd.Node+".cmd" {
				t.Fatalf("wrong command subject %q", subject)
			}
			sent = append(sent, cmd)
			return nil
		},
	}
	return c, &sent
}

func (c *BridgeController) reconcileMeeting(ctx context.Context, meeting string, live bool) error {
	v, err := c.router.reconcileCascade(ctx, meeting, live)
	if err != nil || v.Meeting == "" {
		return err
	}
	return c.publishRoute(ctx, v, live)
}

func storedRoute(t *testing.T, r *Router, store *memoryStore) route {
	t.Helper()
	v, err := parseRoute(store.data, "meeting", r.resources)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func reconcileBridge(t *testing.T, c *BridgeController, live bool) {
	t.Helper()
	if err := c.reconcileMeeting(context.Background(), "meeting", live); err != nil {
		t.Fatal(err)
	}
}

func ackBridge(t *testing.T, r *Router, e edge, state string) bridgeStatus {
	t.Helper()
	s := bridgeStatus{Version: 1, Command: e.Command, Meeting: "meeting", Node: e.Node,
		Generation: e.Generation, Instance: instanceID, State: state, Observed: stamp(r.now())}
	if state == "ready" {
		s.Until = stamp(r.now().Add(5 * time.Second))
	}
	if state == "failed" {
		s.Error = &bridgeError{Code: "connection_failed", Message: "connection unavailable", Retryable: ptr(true)}
	}
	if err := r.applyStatus(context.Background(), s, 0); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestCascadeThresholdReadyGateAndAdditionalCapacity(t *testing.T) {
	r, store := newTestRouter()
	r.nodes["origin-a"] = healthy("origin-a", 69.99)
	r.nodes["edge-a"] = healthy("edge-a", 0)
	r.nodes["edge-b"] = healthy("edge-b", 0)
	install(t, r, store, initialRoute())
	c, sent := testBridgeController(t, r)

	reconcileBridge(t, c, true)
	if len(*sent) != 0 {
		t.Fatal("cascade started below the threshold")
	}
	r.nodes["origin-a"] = healthy("origin-a", 70)
	reconcileBridge(t, c, true)
	first := (*sent)[0]
	if first.Node != "edge-a" || first.UpstreamNode != "origin-a" || first.Operation != "start" || first.Generation != 1 {
		t.Fatalf("wrong initial placement: %+v", first)
	}
	if n, err := r.Select(context.Background(), "meeting"); err != nil || n.ID != "origin-a" {
		t.Fatal("unconfirmed Edge received a participant")
	}

	reconcileBridge(t, c, true)
	if len(storedRoute(t, r, store).Edges) != 1 || (*sent)[1].Command != first.Command {
		t.Fatal("lost Core delivery created another command or Edge")
	}
	ackBridge(t, r, storedRoute(t, r, store).Edges[0], "ready")
	viewer, err := r.Select(context.Background(), "meeting")
	if err != nil || viewer.ID != "edge-a" {
		t.Fatalf("ready Edge not selected: %+v %v", viewer, err)
	}

	r.nodes["edge-a"] = healthy("edge-a", 70)
	reconcileBridge(t, c, true)
	v := storedRoute(t, r, store)
	if len(v.Edges) != 2 || v.Edges[1].Node != "edge-b" || v.Edges[1].Upstream != v.Root {
		t.Fatal("busy Edge did not add star capacity")
	}
}

func TestCascadeReadyLeaseDoesNotResendStart(t *testing.T) {
	r, store := newTestRouter()
	r.nodes["origin-a"] = healthy("origin-a", 70)
	r.nodes["edge-a"] = healthy("edge-a", 0)
	v := initialRoute()
	v.Edges = []edge{readyEdge("edge-a", "origin-a")}
	install(t, r, store, v)
	c, sent := testBridgeController(t, r)
	reconcileBridge(t, c, true)
	if len(*sent) != 0 {
		t.Fatal("fresh ready lease triggered a redundant start")
	}
	r.now = func() time.Time { return testNow.Add(9 * time.Second) }
	reconcileBridge(t, c, true)
	if len(*sent) != 1 || (*sent)[0].Command != commandID {
		t.Fatal("expired lease did not trigger a stable recovery start")
	}
}

func TestCascadeRequiresKnownFreshUpstreamAndBridgeHeadroom(t *testing.T) {
	for _, tc := range []struct {
		name   string
		used   float64
		change func(*Router)
		start  bool
	}{
		{name: "four Mbps", used: 96, start: true},
		{name: "insufficient bridge headroom", used: 96.01},
		{name: "unknown origin load", used: 70, change: func(r *Router) {
			n := r.nodes["origin-a"]
			n.Used, n.Available = nil, nil
			r.nodes[n.ID] = n
		}},
		{name: "stale origin", used: 70, change: func(r *Router) {
			n := r.nodes["origin-a"]
			n.created = testNow.Add(-freshness)
			r.nodes[n.ID] = n
		}},
		{name: "insufficient child bridge headroom", used: 70, change: func(r *Router) {
			n := r.nodes["edge-a"]
			n.Capacity, n.Used, n.Available = 5, ptr(2.0), ptr(3.0)
			r.nodes[n.ID] = n
		}},
		{name: "unknown edge load", used: 70, change: func(r *Router) {
			n := r.nodes["edge-a"]
			n.Used, n.Available = nil, nil
			r.nodes[n.ID] = n
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, store := newTestRouter()
			r.nodes["origin-a"] = healthy("origin-a", tc.used)
			r.nodes["edge-a"] = healthy("edge-a", 0)
			install(t, r, store, initialRoute())
			if tc.change != nil {
				tc.change(r)
			}
			c, sent := testBridgeController(t, r)
			reconcileBridge(t, c, true)
			if (len(*sent) != 0) != tc.start {
				t.Fatal("cascade ignored upstream freshness, known load or 4Mbps headroom")
			}
		})
	}
}

func TestCascadeRetryRefreshesCredentialsAndUsesBridgeURLs(t *testing.T) {
	r, store := newTestRouter()
	r.nodes["origin-a"] = healthy("origin-a", 70)
	r.nodes["edge-a"] = healthy("edge-a", 0)
	install(t, r, store, initialRoute())
	c, sent := testBridgeController(t, r)
	resource := r.resources["edge-a"]
	resource.SignalingURL = "ws://livekit-edge:7880"
	r.resources["edge-a"] = resource
	reconcileBridge(t, c, true)
	first := (*sent)[0]

	r.now = func() time.Time { return testNow.Add(3 * time.Second) }
	reconcileBridge(t, c, true)
	second := (*sent)[1]
	if second.Command != first.Command || second.Generation != first.Generation || second.Issued == first.Issued || second.Expires == first.Expires || second.Upstream.Token == first.Upstream.Token || second.Edge.Token == first.Edge.Token {
		t.Fatal("retry changed identity or retained expired credentials")
	}
	if second.Upstream.URL != r.resources["origin-a"].SignalingURL || second.Edge.URL != r.resources["edge-a"].SignalingURL || second.Upstream.Room != "meeting" || second.Edge.Room != "meeting" {
		t.Fatal("bridge destination did not use trusted resource configuration")
	}
	issued, _ := timestamp(second.Issued)
	expires, _ := timestamp(second.Expires)
	if expires.Sub(issued) != time.Minute || strings.Contains(string(store.data), "jwt:") || strings.Contains(string(store.data), "ws://") {
		t.Fatal("credentials leaked into durable state or command lifetime is wrong")
	}
}

func TestCascadeProactivelyRecoversAPIRestartAndFailedSession(t *testing.T) {
	r, store := newTestRouter()
	r.nodes["origin-a"] = healthy("origin-a", 70)
	r.nodes["edge-a"] = healthy("edge-a", 0)
	v := initialRoute()
	v.Edges = []edge{readyEdge("edge-a", "origin-a")}
	install(t, r, store, v)
	// Новый процесс API не наследует локальное подтверждение предыдущего.
	r.statuses = map[string]statusRecord{}
	c, sent := testBridgeController(t, r)
	reconcileBridge(t, c, true)
	if len(*sent) != 1 || (*sent)[0].Command != commandID || (*sent)[0].Generation != 1 {
		t.Fatal("API restart did not resend existing intent without a viewer")
	}
	n, err := r.Select(context.Background(), "meeting")
	if err != nil || n.ID != "origin-a" {
		t.Fatal("API restart trusted persisted ready")
	}
	ackBridge(t, r, v.Edges[0], "failed")
	reconcileBridge(t, c, true)
	recovered := storedRoute(t, r, store).Edges[0]
	if recovered.Generation != 2 || recovered.Command == commandID || recovered.State != "pending" || recovered.Instance != "" || recovered.Until != "" {
		t.Fatal("failed session was retried without a new generation")
	}
	ackBridge(t, r, recovered, "stopped")
	reconcileBridge(t, c, true)
	if storedRoute(t, r, store).Edges[0].Generation != 3 {
		t.Fatal("stopped session was reused without a new generation")
	}
}

func TestCascadeUnavailableBridgeDoesNotReserveCapacityForever(t *testing.T) {
	r, store := newTestRouter()
	r.nodes["origin-a"] = healthy("origin-a", 70)
	r.nodes["edge-a"] = healthy("edge-a", 0)
	r.nodes["edge-b"] = healthy("edge-b", 0)
	install(t, r, store, initialRoute())
	c, _ := testBridgeController(t, r)
	reconcileBridge(t, c, true)
	original := storedRoute(t, r, store).Edges[0]

	r.now = func() time.Time { return testNow.Add(freshness) }
	for id, n := range r.nodes {
		n.created = r.now()
		r.nodes[id] = n
	}
	reconcileBridge(t, c, true)
	v := storedRoute(t, r, store)
	if len(v.Edges) != 2 || v.Edges[0].Command != original.Command || v.Edges[0].Generation != original.Generation {
		t.Fatal("sidecar outage blocked spare capacity or discarded stable retries")
	}
}

func TestCascadeStopSurvivesPublishFailureAndAPIRestart(t *testing.T) {
	r, store := newTestRouter()
	r.nodes["origin-a"] = healthy("origin-a", 70)
	r.nodes["edge-a"] = healthy("edge-a", 0)
	v := initialRoute()
	v.Edges = []edge{readyEdge("edge-a", "origin-a")}
	install(t, r, store, v)
	c, _ := testBridgeController(t, r)
	c.publish = func(context.Context, string, []byte) error { return errors.New("offline") }
	if err := c.reconcileMeeting(context.Background(), "meeting", false); err == nil {
		t.Fatal("publication failure lost")
	}
	stopping := storedRoute(t, r, store).Edges[0]
	if stopping.Generation != 2 || stopping.Command == commandID || stopping.State != "stopped" || stopping.Instance != "" {
		t.Fatal("stop was not durably fenced before publication")
	}
	n, err := r.Select(context.Background(), "meeting")
	if err != nil || n.ID != "origin-a" {
		t.Fatal("stopped intent retained its old assignment")
	}

	// Новый controller восстанавливает stop из маршрута, не из памяти процесса.
	restarted, sent := testBridgeController(t, r)
	restarted.trackRoute(testEntry{key: "rooms.meeting", data: store.data})
	if !restarted.stopping["meeting"] {
		t.Fatal("unfinished stop was not recovered")
	}
	reconcileBridge(t, restarted, false)
	stop := (*sent)[0]
	if stop.Operation != "stop" || stop.Command != stopping.Command || stop.Generation != stopping.Generation || stop.Upstream != nil || stop.Edge != nil || stop.UpstreamNode != "" {
		t.Fatal("stop retry changed identity or included credentials")
	}
	late := confirmation(v.Edges[0])
	if err := r.applyStatus(context.Background(), late, 0); err == nil {
		t.Fatal("old generation undid durable stop")
	}
	ackBridge(t, r, stopping, "stopped")
	restarted.trackRoute(testEntry{key: "rooms.meeting", data: store.data})
	if restarted.stopping["meeting"] {
		t.Fatal("completed stop retained in recovery worklist")
	}
	before := len(*sent)
	reconcileBridge(t, restarted, false)
	if len(*sent) != before {
		t.Fatal("acknowledged stop was resent unnecessarily")
	}
}

type racingRouteStore struct {
	*memoryStore
	win func()
}

func (s *racingRouteStore) Update(ctx context.Context, key string, data []byte, revision uint64) (uint64, error) {
	if s.win != nil {
		win := s.win
		s.win = nil
		win()
		return 0, jetstream.ErrKeyExists
	}
	return s.memoryStore.Update(ctx, key, data, revision)
}

func TestCascadeCASLoserPublishesOnlyPersistedWinner(t *testing.T) {
	r, store := newTestRouter()
	r.nodes["origin-a"] = healthy("origin-a", 70)
	r.nodes["edge-a"] = healthy("edge-a", 0)
	install(t, r, store, initialRoute())
	winner := initialRoute()
	winner.Edges = []edge{{Node: "edge-a", Upstream: "origin-a", Generation: 1, Command: commandID, State: "pending"}}
	r.routes = &racingRouteStore{memoryStore: store, win: func() {
		store.data = marshal(t, winner)
		store.revision++
	}}
	c, sent := testBridgeController(t, r)
	reconcileBridge(t, c, true)
	if len(*sent) != 1 || (*sent)[0].Command != commandID || (*sent)[0].Generation != 1 {
		t.Fatal("CAS loser published its unpersisted command")
	}
}

func TestCascadeDoesNotPublishAfterFailedCASOrDuringNATSOutage(t *testing.T) {
	for _, outage := range []bool{false, true} {
		t.Run(fmt.Sprintf("outage=%t", outage), func(t *testing.T) {
			r, store := newTestRouter()
			r.nodes["origin-a"] = healthy("origin-a", 70)
			r.nodes["edge-a"] = healthy("edge-a", 0)
			install(t, r, store, initialRoute())
			c, sent := testBridgeController(t, r)
			if outage {
				r.connected = func() bool { return false }
			} else {
				store.updateErr = errors.New("KV unavailable")
			}
			if err := c.reconcileMeeting(context.Background(), "meeting", true); err == nil || len(*sent) != 0 {
				t.Fatal("unconfirmed intent was published")
			}
		})
	}
}

func TestBridgeTerminalGenerationCannotBecomeReadyAgain(t *testing.T) {
	for _, state := range []string{"failed", "stopped"} {
		t.Run(state, func(t *testing.T) {
			r, store := newTestRouter()
			v := initialRoute()
			v.Edges = []edge{readyEdge("edge-a", "origin-a")}
			install(t, r, store, v)
			ackBridge(t, r, v.Edges[0], state)
			r.now = func() time.Time { return testNow.Add(time.Second) }
			late := confirmation(v.Edges[0])
			late.Observed = stamp(r.now())
			late.Until = stamp(r.now().Add(5 * time.Second))
			if err := r.applyStatus(context.Background(), late, 0); err == nil {
				t.Fatal("late ready resurrected a terminal generation")
			}
			if storedRoute(t, r, store).Edges[0].State != state {
				t.Fatal("terminal state was overwritten")
			}
		})
	}
}

func TestBridgeCommandUsesRealNodeClockBeforeJWTTruncation(t *testing.T) {
	r, store := newTestRouter()
	r.now = func() time.Time { return testNow.Add(500 * time.Millisecond) }
	for _, id := range []string{"origin-a", "edge-a"} {
		used := 0.0
		if id == "origin-a" {
			used = 70
		}
		n := healthy(id, used)
		n.created = r.now()
		r.nodes[id] = n
	}
	install(t, r, store, initialRoute())
	c, sent := testBridgeController(t, r)
	reconcileBridge(t, c, true)
	if len(*sent) != 1 || (*sent)[0].Issued != stamp(testNow) {
		t.Fatal("subsecond node freshness was compared to truncated JWT time")
	}
}

type failedBridgeCommit struct{}

func (failedBridgeCommit) pending(context.Context, []string) ([]string, error) {
	return []string{"meeting"}, nil
}

func (failedBridgeCommit) locked(_ context.Context, _ string, reconcile func(bool) (route, error)) (route, bool, error) {
	_, err := reconcile(true)
	if err != nil {
		return route{}, false, err
	}
	return route{}, false, errors.New("SQL commit unavailable")
}

func TestBridgeCommitFailureDoesNotPublishProvisioning(t *testing.T) {
	r, store := newTestRouter()
	r.nodes["origin-a"] = healthy("origin-a", 70)
	r.nodes["edge-a"] = healthy("edge-a", 0)
	install(t, r, store, initialRoute())
	c, sent := testBridgeController(t, r)
	c.store = failedBridgeCommit{}
	if err := c.reconcile(context.Background()); err == nil {
		t.Fatal("SQL commit failure was lost")
	}
	if len(*sent) != 0 {
		t.Fatal("Bridge room started without a committed lifecycle destination")
	}
}

type endedBridgeMeetings struct{}

func (endedBridgeMeetings) pending(context.Context, []string) ([]string, error) {
	return []string{"meeting"}, nil
}
func (endedBridgeMeetings) locked(_ context.Context, _ string, reconcile func(bool) (route, error)) (route, bool, error) {
	v, err := reconcile(false)
	return v, false, err
}

func TestBridgeRechecksMeetingStateAfterAcquiringSQLLock(t *testing.T) {
	r, store := newTestRouter()
	v := initialRoute()
	v.Edges = []edge{readyEdge("edge-a", "origin-a")}
	install(t, r, store, v)
	c, sent := testBridgeController(t, r)
	// Между выборкой live и блокировкой строки end уже завершился.
	c.store = endedBridgeMeetings{}
	if err := c.reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(*sent) != 1 || (*sent)[0].Operation != "stop" {
		t.Fatal("controller published stale start after end")
	}
}
