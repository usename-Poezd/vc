package recording

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"dipl/api/internal/routing"
)

var testNow = time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

const testID = "12345678-1234-4234-8234-123456789abc"

func ptr[T any](value T) *T { return &value }

func stamp(value time.Time) string { return value.UTC().Format(time.RFC3339Nano) }

func marshal(t *testing.T, value any) []byte {
	t.Helper()

	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}

	return data
}

func validStatus() status {
	return status{Version: 1, Meeting: "meeting", Node: "origin-1", Recording: testID,
		State: "recording", Observed: stamp(testNow)}
}

func validDesired() desired {
	return desired{Meeting: "meeting", Node: "origin-1", Recording: testID,
		Phase: "live", State: "pending", Started: testNow.Add(-time.Minute)}
}

func TestStatusValidation(t *testing.T) {
	resources := map[string]routing.Resource{"origin-1": {ID: "origin-1", Recorder: true}, "edge-1": {ID: "edge-1"}}

	for _, tc := range []struct {
		name   string
		modify func(*status)
		valid  bool
	}{
		{"recording", func(*status) {}, true},
		{"finalizing", func(s *status) { s.State = "finalizing" }, true},
		{"failed", func(s *status) { s.State = "failed" }, true},
		{"recorded", func(s *status) { s.State = "recorded"; s.Sequence = ptr(uint64(42)) }, true},
		{"wrong version", func(s *status) { s.Version = 2 }, false},
		{"bad meeting", func(s *status) { s.Meeting = "other.meeting" }, false},
		{"invalid UUID", func(s *status) { s.Recording = "not-a-uuid" }, false},
		{"unknown node", func(s *status) { s.Node = "unknown" }, false},
		{"resource without recorder", func(s *status) { s.Node = "edge-1" }, false},
		{"stale", func(s *status) { s.Observed = stamp(testNow.Add(-freshness - time.Nanosecond)) }, false},
		{"expired boundary", func(s *status) { s.Observed = stamp(testNow.Add(-freshness)) }, false},
		{"fresh boundary", func(s *status) { s.Observed = stamp(testNow.Add(-freshness + time.Nanosecond)) }, true},
		{"future", func(s *status) { s.Observed = stamp(testNow.Add(time.Nanosecond)) }, false},
		{"non UTC", func(s *status) { s.Observed = "2026-12-22T12:00:00+00:00" }, false},
		{"unknown state", func(s *status) { s.State = "ready" }, false},
		{"missing PubAck", func(s *status) { s.State = "recorded" }, false},
		{"zero PubAck", func(s *status) { s.State = "recorded"; s.Sequence = ptr(uint64(0)) }, false},
		{"unexpected PubAck", func(s *status) { s.Sequence = ptr(uint64(1)) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := validStatus()
			tc.modify(&s)

			_, err := parseStatus(marshal(t, s), "recorder."+s.Node+".status", resources, testNow)
			if (err == nil) != tc.valid {
				t.Fatalf("valid=%v, error=%v", tc.valid, err)
			}
		})
	}

	s := validStatus()
	if _, err := parseStatus(marshal(t, s), "recorder.origin-2.status", resources, testNow); err == nil {
		t.Fatal("accepted status from another subject")
	}
}

func TestStatusRejectsMalformedObjects(t *testing.T) {
	data := string(marshal(t, validStatus()))

	for _, payload := range []string{
		`null`, `[]`, data + `{}`,
		strings.Replace(data, `"version":1`, `"version":1,"version":1`, 1),
		strings.Replace(data, `"version":1`, `"Version":1`, 1),
		strings.Replace(data, `"version":1`, `"version":null`, 1),
		strings.Replace(data, `"version":1,`, ``, 1),
		strings.Replace(data, `"state":"recording"`, `"state":"recording","stream_seq":null`, 1),
		strings.Replace(data, `"state":"recording"`, `"state":"recorded","stream_seq":-1`, 1),
		strings.Replace(data, `"state":"recording"`, `"state":"recorded","stream_seq":1.5`, 1),
		strings.Replace(data, `"state":"recording"`, `"state":"recorded","stream_seq":18446744073709551616`, 1),
		strings.Replace(data, `"version":1`, `"version":1,"token":"forbidden"`, 1),
		strings.Repeat(" ", maxMessage+1),
	} {
		if _, err := parseStatus([]byte(payload), "recorder.origin-1.status", map[string]routing.Resource{"origin-1": {ID: "origin-1", Recorder: true}}, testNow); err == nil {
			t.Fatalf("accepted malformed object: %.128s", payload)
		}
	}
}

func TestDelayedAndOutOfPhaseStatuses(t *testing.T) {
	for _, tc := range []struct {
		name   string
		modify func(*desired, *status)
		valid  bool
	}{
		{"live recording", func(*desired, *status) {}, true},
		{"finalizing before end", func(_ *desired, s *status) { s.State = "finalizing" }, false},
		{"recorded before end", func(_ *desired, s *status) { s.State = "recorded" }, false},
		{"failed while live", func(_ *desired, s *status) { s.State = "failed" }, true},
		{"wrong meeting", func(_ *desired, s *status) { s.Meeting = "other" }, false},
		{"wrong Origin", func(_ *desired, s *status) { s.Node = "origin-2" }, false},
		{"old operation", func(_ *desired, s *status) { s.Recording = "22345678-1234-4234-8234-123456789abc" }, false},
		{"old v3 meeting", func(d *desired, _ *status) { d.Recording = "" }, false},
		{"before start", func(d *desired, _ *status) { d.Started = testNow.Add(time.Second) }, false},
		{"late status", func(_ *desired, s *status) { s.Observed = stamp(testNow.Add(-time.Minute)) }, false},
		{"duplicate", func(d *desired, _ *status) { d.Observed = ptr(testNow) }, false},
		{"out of order", func(d *desired, s *status) { d.Observed = ptr(testNow); s.Observed = stamp(testNow.Add(-time.Second)) }, false},
		{"recorded is final", func(d *desired, _ *status) { d.State = "recorded" }, false},
		{"processing is newer", func(d *desired, _ *status) { d.State = "processing" }, false},
		{"ready is newer", func(d *desired, _ *status) { d.State = "ready" }, false},
		{"failed is final", func(d *desired, _ *status) { d.State = "failed" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, s := validDesired(), validStatus()
			tc.modify(&d, &s)

			if got := applicable(d, s, testNow); got != tc.valid {
				t.Fatalf("applicable=%v, expected=%v", got, tc.valid)
			}
		})
	}

	d := validDesired()
	d.Phase, d.Ended = "ended", ptr(testNow.Add(-time.Second))
	for _, state := range []string{"recording", "finalizing", "recorded", "failed"} {
		s := validStatus()
		s.State = state

		if got := applicable(d, s, testNow); got != (state != "recording") {
			t.Fatalf("ended accepted state %q: %v", state, got)
		}
	}

	s := validStatus()
	s.State, s.Observed = "recorded", stamp(testNow.Add(-2*time.Second))
	if applicable(d, s, testNow) {
		t.Fatal("accepted status observed before SQL end")
	}
}

func TestCommandsFollowSQLStateAfterRestart(t *testing.T) {
	d := validDesired()
	d.State = "recording"

	var signedAt time.Time
	sign := func(node, meeting, recording string, now time.Time) (string, error) {
		if node != d.Node || meeting != d.Meeting || recording != d.Recording {
			t.Fatal("signed another operation")
		}
		signedAt = now
		return now.Format(time.RFC3339Nano), nil
	}

	first, err := makeCommand(d, testNow, sign)
	if err != nil {
		t.Fatal(err)
	}
	second, err := makeCommand(d, testNow.Add(time.Second), sign)
	if err != nil {
		t.Fatal(err)
	}
	if first.Version != 2 || second.Version != 2 || first.Action != "start" || first.Token == "" || first.Ended != "" || first.Started != stamp(d.Started) ||
		second.Recording != first.Recording || second.Token == first.Token || !signedAt.Equal(testNow.Add(time.Second)) {
		t.Fatal("reconciliation did not preserve SQL identity and refresh credentials")
	}

	d.Phase, d.Ended = "ended", ptr(testNow)
	stop, err := makeCommand(d, testNow.Add(time.Second), func(string, string, string, time.Time) (string, error) {
		t.Fatal("stop requested a JWT")
		return "", nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if stop.Version != 2 || stop.Action != "stop" || stop.Token != "" || stop.Ended != stamp(*d.Ended) || stop.Recording != first.Recording {
		t.Fatal("stop lost SQL binding or contained credentials")
	}
}

func TestNewIDIsUUIDv4(t *testing.T) {
	id := NewID()
	if !uuidPattern.MatchString(id) || id[14] != '4' || !strings.ContainsRune("89ab", rune(id[19])) {
		t.Fatalf("invalid operation UUID %q", id)
	}
}
