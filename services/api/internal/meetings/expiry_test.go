package meetings

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
)

func expiryClock(now time.Time) func() time.Time {
	return func() time.Time { return now }
}

func TestEmptyObservationContinuity(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, reset := range []string{"none", "occupied", "unknown", "version", "gap", "restart", "clock backwards"} {
		t.Run(reset, func(t *testing.T) {
			var state emptyObservation
			version := int64(1)
			for seconds := 0; seconds <= 175; seconds += 5 {
				var ready bool
				state, ready = observeEmpty(state, version, occupancyEmpty, start.Add(time.Duration(seconds)*time.Second))
				if ready {
					t.Fatal("ended before three minutes")
				}
			}
			state, ready := observeEmpty(state, version, occupancyEmpty, start.Add(179*time.Second))
			if ready {
				t.Fatal("ended at 179 seconds")
			}
			at := start.Add(180 * time.Second)
			switch reset {
			case "occupied":
				state, _ = observeEmpty(state, version, occupancyOccupied, at)
			case "unknown":
				state, _ = observeEmpty(state, version, occupancyUnknown, at)
			case "version":
				version++
			case "gap":
				at = start.Add(190 * time.Second)
			case "restart":
				state = emptyObservation{}
			case "clock backwards":
				at = start.Add(170 * time.Second)
			}
			state, ready = observeEmpty(state, version, occupancyEmpty, at)
			if ready != (reset == "none") {
				t.Fatalf("ready=%v after %s", ready, reset)
			}
			if reset != "none" && !state.emptySince.Equal(at) {
				t.Fatal("old countdown survived reset")
			}
		})
	}
}

type expiryBroker struct {
	mu           sync.Mutex
	replies      map[string]string
	err          error
	calls        []string
	active, peak int
	sqlClosed    *bool
}

func (b *expiryBroker) RequestWithContext(ctx context.Context, subject string, data []byte) (*nats.Msg, error) {
	if b.sqlClosed != nil && !*b.sqlClosed {
		return nil, errors.New("SQL rows still open during occupancy request")
	}
	var req struct {
		Version   int    `json:"version"`
		MeetingID string `json:"meeting_id"`
	}
	if !permissionObject(data, map[string]any{"version": &req.Version, "meeting_id": &req.MeetingID}) || req.Version != 1 || req.MeetingID == "" {
		return nil, errors.New("invalid occupancy request")
	}
	b.mu.Lock()
	b.calls = append(b.calls, subject)
	b.active++
	b.peak = max(b.peak, b.active)
	reply, err := b.replies[subject], b.err
	b.mu.Unlock()
	defer func() { b.mu.Lock(); b.active--; b.mu.Unlock() }()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &nats.Msg{Data: []byte(reply)}, err
}

func TestOccupancyRequiresEveryKnownNode(t *testing.T) {
	roles := map[string]string{"origin": "origin", "edge": "edge", "old": "edge"}
	for _, tc := range []struct {
		name, origin, originReply, edgeReply string
		nodes                                []string
		err                                  error
		want                                 occupancy
		calls                                int
	}{
		{"all empty", "origin", "empty", "empty", []string{"origin", "edge", "edge"}, nil, occupancyEmpty, 2},
		{"edge only person without tracks", "origin", "empty", "occupied", []string{"edge"}, nil, occupancyOccupied, 2},
		{"origin occupied stops edge requests", "origin", "occupied", "", []string{"edge"}, nil, occupancyOccupied, 1},
		{"old replaced node unavailable", "origin", "empty", "empty", []string{"edge", "old"}, nil, occupancyUnknown, 3},
		{"missing origin", "", "empty", "empty", []string{"edge"}, nil, occupancyUnknown, 0},
		{"unknown node", "origin", "empty", "empty", []string{"unconfigured"}, nil, occupancyUnknown, 1},
		{"invalid reply", "origin", "empty", "empty\n", []string{"edge"}, nil, occupancyUnknown, 2},
		{"timeout", "origin", "", "", []string{"edge"}, context.DeadlineExceeded, occupancyUnknown, 1},
		{"disconnected", "origin", "", "", []string{"edge"}, nats.ErrConnectionClosed, occupancyUnknown, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &expiryBroker{replies: map[string]string{"roomctl.origin.occupancy": tc.originReply, "roomctl.edge.occupancy": tc.edgeReply}, err: tc.err}
			got := probeOccupancy(context.Background(), b, roles, occupancyMeeting{id: "meeting", origin: tc.origin, nodes: tc.nodes})
			if got != tc.want || len(b.calls) != tc.calls {
				t.Fatalf("result=%v requests=%v", got, b.calls)
			}
		})
	}
}

type expiryRows struct {
	pgx.Rows
	values [][]any
	index  int
	err    error
	closed *bool
}

func (r *expiryRows) Next() bool { r.index++; return r.index <= len(r.values) }
func (r *expiryRows) Scan(dest ...any) error {
	return (workflowRow{values: r.values[r.index-1]}).Scan(dest...)
}
func (r *expiryRows) Err() error { return r.err }
func (r *expiryRows) Close() {
	if r.closed != nil {
		*r.closed = true
	}
}

type expiryQueryDB struct {
	meetingDB
	values [][]any
	err    error
	closed bool
}

func (db *expiryQueryDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return &expiryRows{values: db.values, closed: &db.closed}, db.err
}

func TestEmptySelectionFailureAndDisappearanceReset(t *testing.T) {
	now := time.Now()
	old := emptyObservation{emptySince: now.Add(-175 * time.Second), lastProbe: now.Add(-5 * time.Second), entryVersion: 1}
	for _, failure := range []error{nil, errors.New("database unavailable")} {
		state := map[string]emptyObservation{"gone": old}
		db := &expiryQueryDB{err: failure}
		err := checkEmptyMeetings(context.Background(), db, nil, nil, state, expiryClock(now))
		if !errors.Is(err, failure) || len(state) != 0 {
			t.Fatalf("failure=%v state=%v", err, state)
		}
	}
}

func TestOccupancyPoolBoundsAndClosesSQLBeforeRequests(t *testing.T) {
	db := &expiryQueryDB{}
	for i := range 24 {
		db.values = append(db.values, []any{strings.Repeat("m", i+1), int64(1), "origin", []string{"edge"}})
	}
	b := &expiryBroker{replies: map[string]string{"roomctl.origin.occupancy": "empty", "roomctl.edge.occupancy": "empty"}, sqlClosed: &db.closed}
	state := map[string]emptyObservation{}
	if err := checkEmptyMeetings(context.Background(), db, b, map[string]string{"origin": "origin", "edge": "edge"}, state, expiryClock(time.Now())); err != nil {
		t.Fatal(err)
	}
	if !db.closed || b.peak > 8 || len(b.calls) != 48 || len(state) != 24 {
		t.Fatalf("closed=%v peak=%d requests=%d states=%d", db.closed, b.peak, len(b.calls), len(state))
	}
}

func TestOccupancyCoreNATS(t *testing.T) {
	url := expiryNATSURL(t)
	api, err := nats.Connect(url, nats.NoReconnect(), nats.CustomInboxPrefix("_INBOX.api"))
	if err != nil {
		t.Fatal(err)
	}
	defer api.Close()
	sfu, err := nats.Connect(url, nats.NoReconnect())
	if err != nil {
		t.Fatal(err)
	}
	defer sfu.Close()
	node := "expiry_" + nats.NewInbox()[7:]
	_, err = sfu.Subscribe("roomctl."+node+".occupancy", func(msg *nats.Msg) {
		if !strings.HasPrefix(msg.Reply, "_INBOX.api.") {
			return
		}
		var fields map[string]any
		if json.Unmarshal(msg.Data, &fields) != nil || len(fields) != 2 || fields["version"] != float64(1) || fields["meeting_id"] != "meeting" {
			return
		}
		_ = msg.Respond([]byte("empty"))
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = sfu.FlushTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
	m := occupancyMeeting{id: "meeting", origin: node}
	if got := probeOccupancy(context.Background(), api, map[string]string{node: "origin"}, m); got != occupancyEmpty {
		t.Fatalf("occupancy=%v", got)
	}
	api.Close()
	if got := probeOccupancy(context.Background(), api, map[string]string{node: "origin"}, m); got != occupancyUnknown {
		t.Fatalf("disconnected occupancy=%v", got)
	}
}
