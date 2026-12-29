package routing

import (
	"encoding/json"
	"math"
	"net/url"
	"strings"
	"time"

	"dipl/api/internal/identifier"
)

func timestamp(s string) (time.Time, bool) {
	if !strings.HasSuffix(s, "Z") {
		return time.Time{}, false
	}

	t, err := time.Parse(time.RFC3339Nano, s)
	return t, err == nil
}

func finite(n float64) bool               { return !math.IsNaN(n) && !math.IsInf(n, 0) }
func metric(n *float64, max float64) bool { return n == nil || finite(*n) && *n >= 0 && *n <= max }
func count(n *int64) bool                 { return n == nil || *n >= 0 }

func parseSnapshot(data []byte, id string) (snapshot, error) {
	var n snapshot
	if decode(data, &n, "node_id", "status", "sfu_healthy", "sfu_started_at", "nic_source", "uplink_cap_mbps", "uplink_used_mbps", "uplink_avail_mbps", "active_rooms", "active_participants", "published_tracks", "packet_loss_percent", "cpu_percent", "updated_at") != nil {
		return n, errUnavailable
	}

	if n.ID != id || !identifier.Valid(n.ID) {
		return n, errUnavailable
	}

	if _, ok := timestamp(n.Updated); !ok {
		return n, errUnavailable
	}

	if !finite(n.Capacity) || n.Capacity <= 0 {
		return n, errUnavailable
	}
	if n.Source != "host" && n.Source != "livekit_metrics" {
		return n, errUnavailable
	}

	switch n.Status {
	case "online":
		if !n.Healthy {
			return n, errUnavailable
		}
	case "unhealthy":
		if n.Healthy {
			return n, errUnavailable
		}
	case "draining":
	default:
		return n, errUnavailable
	}

	if !validSnapshotMetrics(&n) {
		return n, errUnavailable
	}

	return n, nil
}

func parseStatus(data []byte, subject string, resources map[string]Resource, now time.Time) (bridgeStatus, error) {
	var s bridgeStatus
	if decode(data, &s, "version", "command_id", "meeting_id", "node_id", "generation", "bridge_instance_id", "state", "observed_at") != nil {
		return s, errUnavailable
	}

	var fields map[string]json.RawMessage
	_ = json.Unmarshal(data, &fields)
	if _, present := fields["ready_until"]; present && s.State != "ready" {
		return s, errUnavailable
	}

	if s.Error != nil {
		if decode(fields["error"], s.Error, "code", "message", "retryable") != nil {
			return s, errUnavailable
		}
	}

	observed, ok := timestamp(s.Observed)
	if s.Version != 1 || !identifier.Valid(s.Meeting) || !identifier.Valid(s.Node) ||
		resources[s.Node].ID != s.Node || subject != "bridge."+s.Node+".status" {
		return s, errUnavailable
	}
	if s.Generation == 0 || !uuidPattern.MatchString(s.Command) || !uuidPattern.MatchString(s.Instance) {
		return s, errUnavailable
	}

	if !ok || observed.After(now) || now.Sub(observed) >= freshness {
		return s, errUnavailable
	}

	switch s.State {
	case "ready":
		until, ok := timestamp(s.Until)
		if !ok || !until.After(observed) || until.Sub(observed) > freshness || !until.After(now) {
			return s, errUnavailable
		}

	case "starting", "stopped", "failed":
		if s.Until != "" {
			return s, errUnavailable
		}

	default:
		return s, errUnavailable
	}

	if s.State == "failed" {
		if s.Error == nil || !errorCodePattern.MatchString(s.Error.Code) || s.Error.Message == "" || s.Error.Retryable == nil {
			return s, errUnavailable
		}
	} else if s.Error != nil {
		return s, errUnavailable
	}

	return s, nil
}

func validResource(resource Resource) bool {
	return validAddress(resource.SignalingURL, "ws", "wss") &&
		validAddress(resource.ManagementURL, "http", "https") && len(resource.ManagementToken) >= 32
}

func validAddress(address, plain, secure string) bool {
	u, err := url.Parse(address)
	return err == nil && u.Hostname() != "" && (u.Scheme == plain || u.Scheme == secure) &&
		u.User == nil && u.Fragment == "" && u.RawQuery == "" && !u.ForceQuery
}

// Телеметрия может показывать превышение ёмкости; доступный остаток при этом равен нулю.
// Неизвестные использованная и доступная полосы передаются только парой.
func validSnapshotMetrics(n *snapshot) bool {
	if n.Started != nil && (!finite(*n.Started) || *n.Started <= 0) {
		return false
	}
	if !metric(n.Used, math.MaxFloat64) || !metric(n.Available, math.MaxFloat64) || !metric(n.Loss, 100) || !metric(n.CPU, 100) || !count(n.Rooms) || !count(n.Participants) || !count(n.Tracks) || (n.Used == nil) != (n.Available == nil) {
		return false
	}

	if n.Used != nil {
		expected := math.Max(0, n.Capacity-*n.Used)
		if math.Abs(expected-*n.Available) > 1e-9*math.Max(1, n.Capacity) {
			return false
		}
	}

	return true
}
