package meetings

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"dipl/api/internal/mediaresource"
	"github.com/jackc/pgx/v5"
)

func expiryClock(now time.Time) func() time.Time { return func() time.Time { return now } }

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

type mediaCall struct{ node, meeting, user, session, sid string }
type testMedia struct {
	mu           sync.Mutex
	rooms        map[string]mediaresource.Room
	errors       map[string]error
	calls        []string
	closes, ends []mediaCall
	active, peak int
	sqlClosed    *bool
	inspectHook  func(context.Context, string, string) (mediaresource.Room, error)
	closeHook    func(context.Context, mediaCall) error
	endHook      func(context.Context, mediaCall) error
}

func (b *testMedia) Inspect(ctx context.Context, node, meeting string) (mediaresource.Room, error) {
	if b.inspectHook != nil {
		return b.inspectHook(ctx, node, meeting)
	}
	if b.sqlClosed != nil && !*b.sqlClosed {
		return mediaresource.Room{}, errors.New("SQL rows remain open")
	}
	b.mu.Lock()
	b.calls = append(b.calls, node)
	b.active++
	b.peak = max(b.peak, b.active)
	room, ok := b.rooms[node]
	room.Participants = append([]mediaresource.Participant(nil), room.Participants...)
	err := b.errors[node]
	b.mu.Unlock()
	defer func() { b.mu.Lock(); b.active--; b.mu.Unlock() }()
	if ctx.Err() != nil {
		return mediaresource.Room{}, ctx.Err()
	}
	if !ok && err == nil {
		return mediaresource.Room{}, errors.New("unknown resource")
	}
	return room, err
}
func (b *testMedia) Close(ctx context.Context, node, meeting, user, session, sid string) error {
	call := mediaCall{node, meeting, user, session, sid}
	b.mu.Lock()
	b.closes = append(b.closes, call)
	b.mu.Unlock()
	if b.closeHook != nil {
		return b.closeHook(ctx, call)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	room := b.rooms[node]
	kept := room.Participants[:0]
	for _, p := range room.Participants {
		if p.UserID != user || p.SessionID != session || p.SID != sid {
			kept = append(kept, p)
		}
	}
	room.Participants = kept
	b.rooms[node] = room
	return nil
}
func (b *testMedia) End(ctx context.Context, node, meeting string) error {
	call := mediaCall{node: node, meeting: meeting}
	b.mu.Lock()
	b.ends = append(b.ends, call)
	b.mu.Unlock()
	if b.endHook != nil {
		return b.endHook(ctx, call)
	}
	return nil
}

func TestOccupancyRequiresEveryKnownNode(t *testing.T) {
	for _, tc := range []struct {
		name, root         string
		nodes              []string
		rootRoom, edgeRoom mediaresource.Room
		failNode           string
		want               occupancy
		calls              int
	}{
		{name: "all absent", root: "root", nodes: []string{"root", "edge", "edge"}, want: occupancyEmpty, calls: 2},
		{name: "trackless edge", root: "root", nodes: []string{"edge"}, edgeRoom: mediaresource.Room{Exists: true, Participants: []mediaresource.Participant{{State: "active"}}}, want: occupancyOccupied, calls: 2},
		{name: "pending before room", root: "root", nodes: []string{"edge"}, edgeRoom: mediaresource.Room{Participants: []mediaresource.Participant{{State: "pending"}}}, want: occupancyOccupied, calls: 2},
		{name: "root occupied", root: "root", nodes: []string{"edge"}, rootRoom: mediaresource.Room{Exists: true, Participants: []mediaresource.Participant{{State: "joining"}}}, want: occupancyOccupied, calls: 1},
		{name: "old node unavailable", root: "root", nodes: []string{"edge", "old"}, want: occupancyUnknown, calls: 3},
		{name: "missing root", nodes: []string{"edge"}, want: occupancyUnknown},
		{name: "unknown node", root: "root", nodes: []string{"unknown"}, want: occupancyUnknown, calls: 2},
		{name: "timeout", root: "root", failNode: "root", want: occupancyUnknown, calls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			media := &testMedia{rooms: map[string]mediaresource.Room{"root": tc.rootRoom, "edge": tc.edgeRoom}, errors: map[string]error{}}
			if tc.failNode != "" {
				media.errors[tc.failNode] = context.DeadlineExceeded
			}
			got := probeOccupancy(context.Background(), media, occupancyMeeting{id: "meeting", origin: tc.root, nodes: tc.nodes})
			if got != tc.want || len(media.calls) != tc.calls {
				t.Fatalf("result=%v requests=%v", got, media.calls)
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
		err := checkEmptyMeetings(context.Background(), db, nil, state, expiryClock(now))
		if !errors.Is(err, failure) || len(state) != 0 {
			t.Fatalf("failure=%v state=%v", err, state)
		}
	}
}
func TestOccupancyPoolBoundsAndClosesSQLBeforeRequests(t *testing.T) {
	db := &expiryQueryDB{}
	for i := range 24 {
		db.values = append(db.values, []any{strings.Repeat("m", i+1), int64(1), "root", []string{"edge"}})
	}
	media := &testMedia{rooms: map[string]mediaresource.Room{"root": {}, "edge": {}}, sqlClosed: &db.closed}
	state := map[string]emptyObservation{}
	if err := checkEmptyMeetings(context.Background(), db, media, state, expiryClock(time.Now())); err != nil {
		t.Fatal(err)
	}
	if !db.closed || media.peak > 8 || len(media.calls) != 48 || len(state) != 24 {
		t.Fatalf("closed=%v peak=%d requests=%d states=%d", db.closed, media.peak, len(media.calls), len(state))
	}
}
