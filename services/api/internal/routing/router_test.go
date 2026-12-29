package routing

import (
	"context"
	"testing"
	"time"
)

func TestStartCASAndScheduledRetry(t *testing.T) {
	r, store := newTestRouter()
	r.nodes["origin-a"] = healthy("origin-a", 80)
	r.nodes["origin-b"] = healthy("origin-b", 10)

	origin, err := r.Start(context.Background(), "meeting")
	if err != nil {
		t.Fatal(err)
	}
	if origin != "origin-b" {
		t.Fatalf("start returned Origin %q", origin)
	}

	v, err := parseRoute(store.data, "meeting", r.resources)
	if err != nil || v.Root != "origin-b" {
		t.Fatalf("selected %q, err=%v", v.Root, err)
	}

	// Менее загруженный узел не должен вытеснить доступный Origin.
	r.nodes["origin-a"] = healthy("origin-a", 0)
	if _, err := r.Start(context.Background(), "meeting"); err != nil {
		t.Fatal(err)
	}

	v, _ = parseRoute(store.data, "meeting", r.resources)
	if v.Root != "origin-b" {
		t.Fatal("usable Origin migrated")
	}

	delete(r.nodes, "origin-b")
	store.conflicts = 1
	if _, err := r.Start(context.Background(), "meeting"); err != nil {
		t.Fatal(err)
	}

	v, _ = parseRoute(store.data, "meeting", r.resources)
	if v.Root != "origin-a" {
		t.Fatal("failed scheduled retry did not replace unavailable Origin")
	}
}

func TestStartHonorsConcurrentCreation(t *testing.T) {
	r, store := newTestRouter()
	r.nodes["origin-a"] = healthy("origin-a", 0)
	r.nodes["origin-b"] = healthy("origin-b", 20)
	store.onCreate = func() { v := initialRoute(); v.Root = "origin-b"; store.data = marshal(t, v); store.revision = 1 }

	origin, err := r.Start(context.Background(), "meeting")
	if err != nil {
		t.Fatal(err)
	}

	v, _ := parseRoute(store.data, "meeting", r.resources)
	if v.Root != "origin-b" || origin != v.Root {
		t.Fatal("did not return concurrently selected Origin")
	}
}

func TestSelectNeverCreatesOrMigratesOrigin(t *testing.T) {
	r, store := newTestRouter()
	r.nodes["origin-b"] = healthy("origin-b", 0)

	if _, err := r.Select(context.Background(), "meeting"); err == nil || store.data != nil {
		t.Fatal("join created route")
	}

	install(t, r, store, initialRoute())
	if _, err := r.Select(context.Background(), "meeting"); err == nil {
		t.Fatal("join moved unavailable Origin")
	}
}

func TestSelectionThresholdCapacityAndChain(t *testing.T) {
	cases := []struct {
		name   string
		used   float64
		change func(*Router, *route)
		want   string
	}{
		{name: "below threshold", used: 69.99, want: "origin-a"},
		{name: "at threshold", used: 70, want: "edge-a"},
		{name: "child without headroom", used: 70, change: func(r *Router, _ *route) {
			n := r.nodes["edge-a"]
			n.Used = ptr(98.01)
			n.Available = ptr(1.99)
			r.nodes[n.ID] = n
			delete(r.nodes, "edge-b")
		}, want: "origin-a"},

		{name: "expired child selects another ready resource", used: 70, change: func(r *Router, v *route) { e := v.Edges[0]; e.Until = stamp(testNow); v.Edges[0] = e }, want: "edge-b"},
		{name: "stale parent node", used: 70, change: func(r *Router, _ *route) {
			n := r.nodes["edge-a"]
			n.created = testNow.Add(-freshness)
			r.nodes[n.ID] = n
			delete(r.nodes, "edge-b")
		}, want: "origin-a"},

		{name: "child missing confirmation", used: 70, change: func(r *Router, _ *route) {
			delete(r.statuses, statusKey("meeting", "edge-a"))
			delete(r.nodes, "edge-b")
		}, want: "origin-a"},
		{name: "old connection confirmation", used: 70, change: func(r *Router, _ *route) {
			s := r.statuses[statusKey("meeting", "edge-a")]
			s.epoch = 1
			r.statuses[statusKey("meeting", "edge-a")] = s
			delete(r.nodes, "edge-b")
		}, want: "origin-a"},

		{name: "unknown uplink", used: 70, change: func(r *Router, _ *route) {
			n := r.nodes["edge-a"]
			n.Used = nil
			n.Available = nil
			r.nodes[n.ID] = n
			delete(r.nodes, "edge-b")
		}, want: "origin-a"},
		{name: "exact capacity", used: 70, change: func(r *Router, _ *route) {
			for _, id := range []string{"edge-a", "edge-b"} {
				n := r.nodes[id]
				n.Used = ptr(98.0)
				n.Available = ptr(2.0)
				r.nodes[id] = n
			}
		}, want: "edge-a"},

		{name: "insufficient origin", used: 98.01, want: ""},
		{name: "draining origin", used: 70, change: func(r *Router, _ *route) { n := r.nodes["origin-a"]; n.Status = "draining"; r.nodes[n.ID] = n }, want: ""},
		{name: "unhealthy edge", used: 70, change: func(r *Router, _ *route) {
			n := r.nodes["edge-a"]
			n.Status = "unhealthy"
			n.Healthy = false
			r.nodes[n.ID] = n
			delete(r.nodes, "edge-b")
		}, want: "origin-a"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, store := newTestRouter()
			r.nodes["origin-a"] = healthy("origin-a", tc.used)
			r.nodes["edge-a"] = healthy("edge-a", 20)
			r.nodes["edge-b"] = healthy("edge-b", 30)

			v := initialRoute()
			v.Edges = []edge{readyEdge("edge-a", "origin-a"), readyEdge("edge-b", "origin-a")}
			install(t, r, store, v)

			if tc.change != nil {
				tc.change(r, &v)
				store.data = marshal(t, v)
			}

			got, err := r.Select(context.Background(), "meeting")
			if tc.want == "" {
				if err == nil {
					t.Fatalf("selected unavailable %+v", got)
				}
				return
			}

			if err != nil || got.ID != tc.want || got.RootStartedAt != testSFUStarted {
				t.Fatalf("got %+v, %v; want %s", got, err, tc.want)
			}
		})
	}
}

func TestResourceCanBeRootAndChildInDifferentMeetings(t *testing.T) {
	r, store := newTestRouter()
	r.nodes["origin-a"] = healthy("origin-a", 75)
	r.nodes["edge-a"] = healthy("edge-a", 70)

	first := initialRoute()
	first.Edges = []edge{readyEdge("edge-a", "origin-a")}
	install(t, r, store, first)
	n, err := r.Select(context.Background(), first.Meeting)
	if err != nil || n.ID != "edge-a" || n.RootID != "origin-a" || n.BridgeSession == "" {
		t.Fatalf("first meeting child: %+v, %v", n, err)
	}

	second := route{Version: 1, Meeting: "second", Root: "edge-a", RootStarted: testSFUStarted,
		Edges: []edge{readyEdge("origin-a", "edge-a")}, Updated: stamp(testNow)}
	install(t, r, store, second)
	n, err = r.Select(context.Background(), second.Meeting)
	if err != nil || n.ID != "origin-a" || n.RootID != "edge-a" || n.BridgeSession == "" {
		t.Fatalf("same resources in reversed meeting roles: %+v, %v", n, err)
	}
	if r.RecorderNode("origin-a") != "origin-a" || r.RecorderNode("edge-a") != "" {
		t.Fatal("recorder capability followed meeting role rather than resource configuration")
	}
}

func TestEdgeSelectionRequiresPairProbe(t *testing.T) {
	r, store := newTestRouter()
	r.nodes["origin-a"] = healthy("origin-a", 70)
	r.nodes["edge-a"] = healthy("edge-a", 0)
	v := initialRoute()
	v.Edges = []edge{readyEdge("edge-a", "origin-a")}
	install(t, r, store, v)
	r.probe = nil
	n, err := r.Select(context.Background(), v.Meeting)
	if err != nil || n.ID != v.Root || n.BridgeSession != "" {
		t.Fatalf("missing readiness probe assigned an unverified child: %+v, %v", n, err)
	}
}

func TestRootProcessRestartFencesDirectAndChildAdmission(t *testing.T) {
	for _, withChild := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct", true: "child"}[withChild], func(t *testing.T) {
			r, store := newTestRouter()
			r.nodes["origin-a"] = healthy("origin-a", 70)
			r.nodes["edge-a"] = healthy("edge-a", 0)
			v := initialRoute()
			expected := Node{ID: v.Root, RootID: v.Root, RootStartedAt: v.RootStarted}
			if withChild {
				v.Edges = []edge{readyEdge("edge-a", v.Root)}
				expected.ID = "edge-a"
				expected.BridgeSession = commandID + ":" + instanceID
			}
			install(t, r, store, v)
			if err := r.Validate(context.Background(), v.Meeting, expected); err != nil {
				t.Fatalf("initial live process rejected: %v", err)
			}
			before := string(store.data)
			n := r.nodes[v.Root]
			n.Started = ptr(testSFUStarted + 1)
			n.created = testNow
			r.nodes[v.Root] = n

			if _, err := r.Select(context.Background(), v.Meeting); err == nil {
				t.Fatal("new admission accepted a restarted Root")
			}
			if err := r.Validate(context.Background(), v.Meeting, expected); err == nil {
				t.Fatal("resume accepted a restarted Root")
			}
			c, sent := testBridgeController(t, r)
			if err := c.reconcileMeeting(context.Background(), v.Meeting, true); err == nil || len(*sent) != 0 {
				t.Fatal("Bridge controller restored links against lost root state")
			}
			if string(store.data) != before {
				t.Fatal("active route automatically rebound to a restarted Root")
			}
		})
	}
}

func TestValidateRejectsSignedRootEpochMismatch(t *testing.T) {
	r, store := newTestRouter()
	r.nodes["origin-a"] = healthy("origin-a", 0)
	v := initialRoute()
	install(t, r, store, v)
	for _, epoch := range []float64{0, testSFUStarted + 0.125} {
		if err := r.Validate(context.Background(), v.Meeting, Node{
			ID: v.Root, RootID: v.Root, RootStartedAt: epoch,
		}); err == nil {
			t.Fatal("signed assignment epoch did not match the route")
		}
	}
}

func TestAgentRefreshDoesNotFenceUnchangedSFUProcess(t *testing.T) {
	r, store := newTestRouter()
	n := healthy("origin-a", 0)
	r.nodes[n.ID] = n
	install(t, r, store, initialRoute())
	r.applyNode(r.nodes, r.revisions, testEntry{key: "nodes." + n.ID,
		data: marshal(t, n.snapshot), rev: 99, created: testNow})
	got, err := r.Select(context.Background(), "meeting")
	if err != nil || got.ID != n.ID {
		t.Fatalf("new Agent snapshot fenced the same SFU process: %+v, %v", got, err)
	}
}

func TestFirstRoomBindsKnownProcessAndUnknownProcessCannotStart(t *testing.T) {
	r, store := newTestRouter()
	n := healthy("origin-a", 0)
	n.Started = nil
	r.nodes[n.ID] = n
	if _, err := r.Start(context.Background(), "meeting"); err == nil || store.data != nil {
		t.Fatal("Root selected without a known SFU process")
	}
	n.Started = ptr(testSFUStarted)
	r.nodes[n.ID] = n
	root, err := r.Start(context.Background(), "meeting")
	if err != nil || root != n.ID {
		t.Fatalf("first-ever room could not bind a healthy SFU: %s, %v", root, err)
	}
	v := storedRoute(t, r, store)
	if v.RootStarted != testSFUStarted {
		t.Fatal("route did not bind the SFU process")
	}
	if _, err := r.Select(context.Background(), "meeting"); err != nil {
		t.Fatal("absence of an earlier room was treated as a Root restart")
	}
}

func TestNodeFreshnessUsesKVTime(t *testing.T) {
	for _, tc := range []struct {
		name string
		age  time.Duration
		good bool
	}{{"before TTL", freshness - time.Nanosecond, true}, {"at TTL", freshness, false}, {"future record", -time.Nanosecond, false}} {
		t.Run(tc.name, func(t *testing.T) {
			r, store := newTestRouter()
			n := healthy("origin-a", 0)
			n.created = testNow.Add(-tc.age)
			n.Updated = stamp(testNow.Add(-time.Hour))
			r.nodes[n.ID] = n
			install(t, r, store, initialRoute())

			_, err := r.Select(context.Background(), "meeting")
			if (err == nil) != tc.good {
				t.Fatalf("err=%v", err)
			}
		})
	}
}
