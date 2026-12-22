package routing

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestNodeMetricValidation(t *testing.T) {
	cases := []struct {
		name   string
		change func(map[string]any)
	}{
		{"missing nullable metric", func(m map[string]any) { delete(m, "uplink_used_mbps") }},
		{"null health", func(m map[string]any) { m["sfu_healthy"] = nil }},
		{"mismatched availability", func(m map[string]any) { m["uplink_avail_mbps"] = 99 }},
		{"half unknown", func(m map[string]any) { m["uplink_used_mbps"] = nil }},

		{"negative count", func(m map[string]any) { m["active_rooms"] = -1 }},
		{"fractional count", func(m map[string]any) { m["active_rooms"] = 0.5 }},
		{"loss out of range", func(m map[string]any) { m["packet_loss_percent"] = 101 }},

		{"unknown role", func(m map[string]any) { m["role"] = "relay" }},
		{"spoofed identity", func(m map[string]any) { m["node_id"] = "origin-b" }},
		{"health contradiction", func(m map[string]any) { m["sfu_healthy"] = false }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var m map[string]any
			_ = json.Unmarshal(marshal(t, healthy("origin-a", "origin", 10).snapshot), &m)
			tc.change(m)

			if _, err := parseSnapshot(marshal(t, m), "origin-a", "origin"); err == nil {
				t.Fatal("accepted invalid snapshot")
			}
		})
	}

	n := healthy("origin-a", "origin", 120)
	if _, err := parseSnapshot(marshal(t, n.snapshot), n.ID, n.Role); err != nil {
		t.Fatal("oversubscribed telemetry must remain valid")
	}

	n.Used = nil
	n.Available = nil
	if _, err := parseSnapshot(marshal(t, n.snapshot), n.ID, n.Role); err != nil {
		t.Fatal("unknown telemetry must remain valid")
	}
}

func TestGraphValidation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		edges []edge
	}{
		{"duplicate", []edge{readyEdge("edge-a", "origin-a"), readyEdge("edge-a", "origin-a")}},
		{"self cycle", []edge{readyEdge("edge-a", "edge-a")}},
		{"cycle", []edge{readyEdge("edge-a", "edge-b"), readyEdge("edge-b", "edge-a")}},
		{"missing parent", []edge{readyEdge("edge-a", "edge-c")}},
		{"wrong origin", []edge{readyEdge("edge-a", "origin-b")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := newTestRouter()
			v := initialRoute()
			v.Edges = tc.edges

			if _, err := parseRoute(marshal(t, v), v.Meeting, r.roles); err == nil {
				t.Fatal("invalid graph accepted")
			}
		})
	}
}

func TestBridgeStatusValidation(t *testing.T) {
	base := confirmation(readyEdge("edge-a", "origin-a"))
	r, _ := newTestRouter()

	cases := []struct {
		name    string
		change  func(*bridgeStatus)
		subject string
	}{
		{"subject spoof", func(*bridgeStatus) {}, "bridge.edge-b.status"},
		{"future observation", func(s *bridgeStatus) { s.Observed = stamp(testNow.Add(time.Second)) }, ""},
		{"expired", func(s *bridgeStatus) { s.Until = stamp(testNow) }, ""},
		{"overlong lease", func(s *bridgeStatus) { s.Until = stamp(testNow.Add(10 * time.Second)) }, ""},
		{"unknown instance", func(s *bridgeStatus) { s.Instance = "" }, ""},
		{"failed without error", func(s *bridgeStatus) { s.State = "failed"; s.Until = "" }, ""},
		{"starting with lease", func(s *bridgeStatus) { s.State = "starting" }, ""},
	}

	if _, err := parseStatus(marshal(t, base), "bridge.edge-a.status", r.roles, testNow); err != nil {
		t.Fatal(err)
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := base
			tc.change(&s)

			subject := tc.subject
			if subject == "" {
				subject = "bridge.edge-a.status"
			}

			if _, err := parseStatus(marshal(t, s), subject, r.roles, testNow); err == nil {
				t.Fatal("invalid status accepted")
			}
		})
	}

	data := marshal(t, base)
	data = []byte(strings.Replace(string(data), `"version":1`, `"version":1,"version":1`, 1))
	if _, err := parseStatus(data, "bridge.edge-a.status", r.roles, testNow); err == nil {
		t.Fatal("duplicate member accepted")
	}
}
