package routing

import (
	"context"
	"errors"
	"testing"
	"time"
)

func probeTestRouter(t *testing.T) (*Router, *memoryStore, route) {
	t.Helper()
	r, store := newTestRouter()
	r.nodes["origin-a"] = healthy("origin-a", 70)
	r.nodes["edge-a"] = healthy("edge-a", 0)
	v := initialRoute()
	v.Edges = []edge{readyEdge("edge-a", "origin-a")}
	install(t, r, store, v)
	return r, store, v
}

func TestViewerProbeConfirmsCurrentSessionWithoutUpdatingKV(t *testing.T) {
	r, store, v := probeTestRouter(t)
	revision := store.revision
	calls := 0
	r.probe = func(ctx context.Context, actual route, e edge) (bridgeStatus, error) {
		calls++
		deadline, bounded := ctx.Deadline()
		if !bounded || time.Until(deadline) > 250*time.Millisecond || actual.Meeting != v.Meeting || e.Node != "edge-a" {
			t.Fatal("probe was unbounded or targeted another session")
		}
		s := confirmation(e)
		s.Observed = stamp(testNow)
		s.Until = stamp(testNow.Add(5 * time.Second))
		return s, nil
	}
	n, err := r.Select(context.Background(), "meeting")
	if err != nil || n.ID != "edge-a" || n.BridgeSession != v.Edges[0].Command+":"+v.Edges[0].Instance || calls != 1 || store.revision != revision {
		t.Fatalf("confirmed viewer assignment failed: %+v %v", n, err)
	}
}

func TestViewerProbeRejectsOutageAndMismatchedResponses(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*bridgeStatus)
		fail   bool
	}{
		{name: "timeout", fail: true},
		{name: "meeting", change: func(s *bridgeStatus) { s.Meeting = "other" }},
		{name: "node", change: func(s *bridgeStatus) { s.Node = "edge-b" }},
		{name: "command", change: func(s *bridgeStatus) { s.Command = instanceID }},
		{name: "generation", change: func(s *bridgeStatus) { s.Generation++ }},
		{name: "instance", change: func(s *bridgeStatus) { s.Instance = otherInstance }},
		{name: "not ready", change: func(s *bridgeStatus) { s.State = "starting"; s.Until = "" }},
		{name: "expired", change: func(s *bridgeStatus) { s.Until = stamp(testNow) }},
		{name: "future", change: func(s *bridgeStatus) { s.Observed = stamp(testNow.Add(time.Second)) }},
		{name: "old response", change: func(s *bridgeStatus) { s.Observed = stamp(testNow.Add(-2 * time.Second)) }},
		{name: "excessive lease", change: func(s *bridgeStatus) { s.Until = stamp(testNow.Add(11 * time.Second)) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, _, _ := probeTestRouter(t)
			r.probe = func(_ context.Context, _ route, e edge) (bridgeStatus, error) {
				if tc.fail {
					return bridgeStatus{}, context.DeadlineExceeded
				}
				s := confirmation(e)
				tc.change(&s)
				return s, nil
			}
			n, err := r.Select(context.Background(), "meeting")
			if err != nil || n.ID != "origin-a" || n.BridgeSession != "" {
				t.Fatal("probe failure assigned a stale Edge instead of eligible Origin")
			}
		})
	}
}

func TestViewerProbeRechecksCASAndNodeAvailability(t *testing.T) {
	for _, tc := range []struct {
		name string
		act  func(*Router, *memoryStore, route)
		want string
	}{
		{name: "same command new process", want: "origin-a", act: func(_ *Router, store *memoryStore, v route) {
			v.Edges[0].Instance = otherInstance
			store.data = marshal(t, v)
			store.revision++
		}},
		{name: "same process new command", want: "origin-a", act: func(_ *Router, store *memoryStore, v route) {
			v.Edges[0].Command = otherInstance
			store.data = marshal(t, v)
			store.revision++
		}},
		{name: "generation changes", want: "origin-a", act: func(r *Router, store *memoryStore, v route) {
			v.Edges[0].Generation++
			v.Edges[0].Command = instanceID
			v.Edges[0].State = "pending"
			v.Edges[0].Instance, v.Edges[0].Observed, v.Edges[0].Until = "", "", ""
			store.data = marshal(t, v)
			store.revision++
		}},
		{name: "failed during probe", want: "origin-a", act: func(r *Router, _ *memoryStore, v route) {
			ackBridge(t, r, v.Edges[0], "failed")
		}},
		{name: "Root process restarted during probe", act: func(r *Router, _ *memoryStore, v route) {
			n := r.nodes[v.Root]
			n.Started = ptr(testSFUStarted + 1)
			r.nodes[v.Root] = n
		}},
		{name: "origin unavailable", act: func(r *Router, _ *memoryStore, _ route) {
			n := r.nodes["origin-a"]
			n.Healthy = false
			r.nodes[n.ID] = n
		}},
		{name: "NATS unavailable", act: func(r *Router, _ *memoryStore, _ route) {
			r.connected = func() bool { return false }
		}},
		{name: "KV unavailable", act: func(_ *Router, store *memoryStore, _ route) {
			store.getErr = errors.New("KV unavailable")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, store, v := probeTestRouter(t)
			r.probe = func(_ context.Context, _ route, e edge) (bridgeStatus, error) {
				tc.act(r, store, v)
				return confirmation(e), nil
			}
			n, err := r.Select(context.Background(), "meeting")
			if tc.want == "" {
				if err == nil {
					t.Fatal("probe assigned a viewer after dependencies became unavailable")
				}
			} else if err != nil || n.ID != tc.want {
				t.Fatalf("wrong safe fallback: %+v %v", n, err)
			}
		})
	}
}

func TestUnconfirmedEdgeNeverSendsJoinProbe(t *testing.T) {
	r, store, v := probeTestRouter(t)
	r.probe = func(context.Context, route, edge) (bridgeStatus, error) {
		t.Fatal("pending Edge was probed")
		return bridgeStatus{}, errUnavailable
	}
	v.Edges[0].State = "pending"
	v.Edges[0].Instance, v.Edges[0].Observed, v.Edges[0].Until = "", "", ""
	store.data = marshal(t, v)
	if n, err := r.Select(context.Background(), "meeting"); err != nil || n.ID != "origin-a" {
		t.Fatal("unconfirmed viewer did not stay on Origin")
	}
}
