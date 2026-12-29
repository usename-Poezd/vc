package agent

import (
	"encoding/json"
	"math"
	"testing"
	"time"
)

func closeFloat(t *testing.T, got *float64, want float64) {
	t.Helper()

	if got == nil || math.Abs(*got-want) > 1e-8 {
		t.Fatalf("got %v, want %g", got, want)
	}
}

func TestUplinkUsesElapsedTimeAndDoesNotCapUsage(t *testing.T) {
	w := counterWindow{duration: 6 * time.Second}
	start := time.Unix(100, 0)

	used, avail := uplink(&w, start, map[string]float64{"a": 100, "b": 10}, 2)
	if used != nil || avail != nil {
		t.Fatal("first measurement must be unknown")
	}

	used, avail = uplink(&w, start.Add(1500*time.Millisecond), map[string]float64{"a": 500100, "b": 250010}, 2)
	closeFloat(t, used, 4)
	closeFloat(t, avail, 0)

	used, avail = uplink(&w, start.Add(3500*time.Millisecond), map[string]float64{"a": 500100, "b": 250010}, 2)
	closeFloat(t, used, 6.0/3.5)
	closeFloat(t, avail, 2-6.0/3.5)
}

func TestUplinkResetsOnLossResetIdentityAndComposition(t *testing.T) {
	start := time.Unix(100, 0)

	for _, tc := range []struct {
		name string
		next map[string]float64
	}{
		{"source lost", nil},
		{"reset hidden by growth", map[string]float64{"a": 0, "b": 1000}},
		{"new series", map[string]float64{"a": 101, "b": 101, "c": 1}},
		{"series removed", map[string]float64{"a": 101}},
		{"interface replaced", map[string]float64{"new-a": 101, "new-b": 101}},
		{"invalid counter", map[string]float64{"a": math.NaN(), "b": 101}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := counterWindow{duration: 6 * time.Second}
			uplink(&w, start, map[string]float64{"a": 100, "b": 100}, 100)

			used, avail := uplink(&w, start.Add(time.Second), tc.next, 100)
			if used != nil || avail != nil {
				t.Fatal("changed or missing source retained old rate")
			}

			used, avail = uplink(&w, start.Add(2*time.Second), map[string]float64{"a": 102, "b": 102}, 100)
			if tc.name == "source lost" || tc.name == "invalid counter" {
				if used != nil || avail != nil {
					t.Fatal("restored source needs two points")
				}
			}
		})
	}
}

func TestUplinkWindowAndNonIncreasingTime(t *testing.T) {
	start := time.Unix(100, 0)
	w := counterWindow{duration: 6 * time.Second}

	for seconds := 0; seconds <= 6; seconds++ {
		uplink(&w, start.Add(time.Duration(seconds)*time.Second), map[string]float64{"a": float64(seconds * 1_000_000)}, 100)
	}

	used, _ := uplink(&w, start.Add(7*time.Second), map[string]float64{"a": 7_000_000}, 100)
	closeFloat(t, used, 8)
	if len(w.points) != 7 || !w.points[0].at.Equal(start.Add(time.Second)) {
		t.Fatal("window retained expired baseline")
	}

	used, _ = uplink(&w, start.Add(7*time.Second), map[string]float64{"a": 7_000_000}, 100)
	if used != nil {
		t.Fatal("duplicate timestamp must invalidate rate")
	}

	used, _ = uplink(&w, start.Add(20*time.Second), map[string]float64{"a": 8_000_000}, 100)
	if used != nil {
		t.Fatal("gap longer than window must not reuse expired point")
	}
}

func TestPacketLossWeightedObservationsAndNoObservations(t *testing.T) {
	start := time.Unix(100, 0)
	w := counterWindow{duration: 6 * time.Second}
	first := map[string]float64{"sa": 10, "ca": 100, "sb": 30, "cb": 10}

	if packetLoss(&w, start, first) != nil {
		t.Fatal("first sample must be unknown")
	}

	closeFloat(t, packetLoss(&w, start.Add(time.Second), map[string]float64{"sa": 11, "ca": 101, "sb": 60, "cb": 20}), 31.0/11)

	w.reset()
	packetLoss(&w, start, first)

	if packetLoss(&w, start.Add(time.Second), first) != nil {
		t.Fatal("zero observations must be unknown")
	}

	if packetLoss(&w, start.Add(2*time.Second), map[string]float64{"sa": 1, "ca": 1, "sb": 100, "cb": 100}) != nil {
		t.Fatal("reset of one histogram must invalidate window")
	}

	if packetLoss(&w, start.Add(3*time.Second), nil) != nil {
		t.Fatal("missing histogram must be unknown")
	}
}

func TestHealthRequiresTwoFailuresAndRecoversImmediately(t *testing.T) {
	var state healthState

	for _, step := range []struct{ ok, healthy, changed bool }{
		{false, false, false}, {true, true, true}, {false, true, false}, {true, true, false},
		{false, true, false}, {false, false, true}, {false, false, false}, {true, true, true},
	} {
		if changed := state.observe(step.ok); changed != step.changed || state.healthy != step.healthy {
			t.Fatalf("unexpected health transition for success=%v", step.ok)
		}
	}
}

func TestSnapshotIncludesUnknownFieldsAsNull(t *testing.T) {
	snapshot := initialSnapshot(Config{NodeID: "edge-1", NICSource: "host", UplinkCapMbps: 100})
	snapshot.UpdatedAt = time.Unix(100, 0).UTC()

	data, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}

	var decoded map[string]any
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}

	for _, field := range []string{"sfu_started_at", "uplink_used_mbps", "uplink_avail_mbps", "active_rooms", "active_participants", "published_tracks", "packet_loss_percent", "cpu_percent"} {
		if value, ok := decoded[field]; !ok || value != nil {
			t.Fatalf("%s must be present and null", field)
		}
	}

	if decoded["status"] != "unhealthy" || decoded["sfu_healthy"] != false || decoded["updated_at"] != "1970-01-01T00:01:40Z" {
		t.Fatal("invalid initial status or UTC timestamp")
	}

	if _, exists := decoded["role"]; exists {
		t.Fatal("telemetry must not assign a resource role")
	}
	if _, exists := decoded["public_ws_url"]; exists {
		t.Fatal("telemetry must not assign signaling destinations")
	}
}
