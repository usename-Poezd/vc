package routing

import (
	"context"
	"testing"
	"time"
)

func TestStartCASAndScheduledRetry(t *testing.T) {
	r, store := newTestRouter()
	r.nodes["origin-a"] = healthy("origin-a", "origin", 80)
	r.nodes["origin-b"] = healthy("origin-b", "origin", 10)

	origin, err := r.Start(context.Background(), "meeting")
	if err != nil {
		t.Fatal(err)
	}
	if origin != "origin-b" {
		t.Fatalf("start returned Origin %q", origin)
	}

	v, err := parseRoute(store.data, "meeting", r.roles)
	if err != nil || v.Origin != "origin-b" {
		t.Fatalf("selected %q, err=%v", v.Origin, err)
	}

	// Менее загруженный узел не должен вытеснить доступный Origin.
	r.nodes["origin-a"] = healthy("origin-a", "origin", 0)
	if _, err := r.Start(context.Background(), "meeting"); err != nil {
		t.Fatal(err)
	}

	v, _ = parseRoute(store.data, "meeting", r.roles)
	if v.Origin != "origin-b" {
		t.Fatal("usable Origin migrated")
	}

	delete(r.nodes, "origin-b")
	store.conflicts = 1
	if _, err := r.Start(context.Background(), "meeting"); err != nil {
		t.Fatal(err)
	}

	v, _ = parseRoute(store.data, "meeting", r.roles)
	if v.Origin != "origin-a" {
		t.Fatal("failed scheduled retry did not replace unavailable Origin")
	}
}

func TestStartHonorsConcurrentCreation(t *testing.T) {
	r, store := newTestRouter()
	r.nodes["origin-a"] = healthy("origin-a", "origin", 0)
	r.nodes["origin-b"] = healthy("origin-b", "origin", 20)
	store.onCreate = func() { v := initialRoute(); v.Origin = "origin-b"; store.data = marshal(t, v); store.revision = 1 }

	origin, err := r.Start(context.Background(), "meeting")
	if err != nil {
		t.Fatal(err)
	}

	v, _ := parseRoute(store.data, "meeting", r.roles)
	if v.Origin != "origin-b" || origin != v.Origin {
		t.Fatal("did not return concurrently selected Origin")
	}
}

func TestSelectNeverCreatesOrMigratesOrigin(t *testing.T) {
	r, store := newTestRouter()
	r.nodes["origin-b"] = healthy("origin-b", "origin", 0)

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
		{name: "only deep edge", used: 70, change: func(r *Router, _ *route) {
			n := r.nodes["edge-a"]
			n.Used = ptr(98.01)
			n.Available = ptr(1.99)
			r.nodes[n.ID] = n
		}, want: "origin-a"},

		{name: "expired parent", used: 70, change: func(r *Router, v *route) { e := v.Edges[0]; e.Until = stamp(testNow); v.Edges[0] = e }, want: "origin-a"},
		{name: "stale parent node", used: 70, change: func(r *Router, _ *route) {
			n := r.nodes["edge-a"]
			n.created = testNow.Add(-freshness)
			r.nodes[n.ID] = n
		}, want: "origin-a"},

		{name: "parent missing confirmation", used: 70, change: func(r *Router, _ *route) { delete(r.statuses, statusKey("meeting", "edge-a")) }, want: "origin-a"},
		{name: "old connection confirmation", used: 70, change: func(r *Router, _ *route) {
			s := r.statuses[statusKey("meeting", "edge-a")]
			s.epoch = 1
			r.statuses[statusKey("meeting", "edge-a")] = s
		}, want: "origin-a"},

		{name: "unknown uplink", used: 70, change: func(r *Router, _ *route) { n := r.nodes["edge-a"]; n.Used = nil; n.Available = nil; r.nodes[n.ID] = n }, want: "origin-a"},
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
		}, want: "origin-a"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, store := newTestRouter()
			r.nodes["origin-a"] = healthy("origin-a", "origin", tc.used)
			r.nodes["edge-a"] = healthy("edge-a", "edge", 20)
			r.nodes["edge-b"] = healthy("edge-b", "edge", 10)

			v := initialRoute()
			v.Edges = []edge{readyEdge("edge-a", "origin-a"), readyEdge("edge-b", "edge-a")}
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

			if err != nil || got.ID != tc.want {
				t.Fatalf("got %+v, %v; want %s", got, err, tc.want)
			}
		})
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
			n := healthy("origin-a", "origin", 0)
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
