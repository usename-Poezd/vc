package meetings

import (
	"context"
	"errors"
	"testing"
	"time"

	"dipl/api/internal/mediaresource"
	"github.com/jackc/pgx/v5"
)

// Nested transactions keep HTTP fixture changes inside their caller's rollback.
type admissionPostgresDB struct{ pgx.Tx }

func (db admissionPostgresDB) BeginTx(ctx context.Context, _ pgx.TxOptions) (pgx.Tx, error) {
	return db.Tx.Begin(ctx)
}

type admissionPlacement struct {
	starts, joins int
	node          string
}

func (p *admissionPlacement) Start(context.Context, string) (string, error) {
	p.starts++
	return "origin", nil
}
func (*admissionPlacement) RecorderNode(root string) string { return root }
func (p *admissionPlacement) Join(_ context.Context, meeting, user, join string, _ JoinIdentity) (Connection, error) {
	p.joins++
	return Connection{MeetingID: meeting, NodeID: p.node, RootID: "origin", RootStartedAt: 1, BridgeSession: "command:instance", Token: "test-token", AudioMode: "native", ExpiresAt: time.Now().Add(time.Minute)}, nil
}

func (f *expiryFixture) candidate(meeting, user, session, node string) SessionRequest {
	f.t.Helper()
	expires := time.Now().Add(time.Minute)
	bridge := "command:instance"
	if node == "origin" {
		bridge = ""
	}
	tx, err := f.runtime.Begin(f.ctx)
	if err != nil {
		f.t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(f.ctx, `SELECT meeting_id FROM meetings WHERE meeting_id=$1 FOR UPDATE`, meeting); err != nil {
		f.t.Fatal(err)
	}
	identity := JoinIdentity{Name: "Test person", DefaultCamera: true}
	if err = insertParticipant(f.ctx, tx, meeting, user, node, session, false, identity.Name); err != nil {
		f.t.Fatal(err)
	}
	if err = insertCandidate(f.ctx, tx, meeting, user, session, Connection{NodeID: node, RootID: "origin", RootStartedAt: 1, BridgeSession: bridge, ExpiresAt: expires}, identity); err != nil {
		f.t.Fatal(err)
	}
	if err = tx.Commit(f.ctx); err != nil {
		f.t.Fatal(err)
	}
	return SessionRequest{MeetingID: meeting, UserID: user, SessionID: session, NodeID: node, RootID: "origin", RootStartedAt: 1, BridgeSession: bridge, TokenExpiresAt: expires}
}

func TestMediaSessionsPostgresRootWithoutRecorder(t *testing.T) {
	f := newExpiryFixture(t)
	for _, recorder := range []string{"", "recording_resource"} {
		id := f.add("account", "scheduled", time.Now(), time.Time{}, 0)
		tx, err := f.runtime.Begin(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = updateMeetingState(f.ctx, tx, id, "live", "root_resource", recorder); err != nil {
			_ = tx.Rollback(f.ctx)
			t.Fatal(err)
		}
		if err = tx.Commit(f.ctx); err != nil {
			t.Fatal(err)
		}
		var root, target string
		var assigned bool
		err = f.admin.QueryRow(f.ctx, `SELECT root_node_id, COALESCE(recording_node_id,''), recording_id IS NOT NULL FROM meetings WHERE meeting_id=$1`, id).Scan(&root, &target, &assigned)
		if err != nil || root != "root_resource" || target != recorder || assigned != (recorder != "") {
			t.Fatalf("root=%q target=%q recording assigned=%v error=%v", root, target, assigned, err)
		}
	}
}

func TestMediaSessionsPostgresCandidateDoesNotReplaceCurrent(t *testing.T) {
	f := newExpiryFixture(t)
	now := time.Now()
	id := f.add("account", "live", now, now, 0)
	media := &testMedia{rooms: map[string]mediaresource.Room{"origin": {}, "edge": {}}}
	store := NewSessionStore(f.runtime, media)
	first := f.candidate(id, "person", "first", "edge")
	a, err := store.Claim(f.ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Bind(f.ctx, "PA_original"); err != nil {
		t.Fatal(err)
	}
	if err = a.Finish(f.ctx); err != nil {
		t.Fatal(err)
	}
	second := f.candidate(id, "person", "second", "edge")
	if _, err = store.Check(f.ctx, first); err != nil {
		t.Fatalf("candidate displaced current: %v", err)
	}
	third := f.candidate(id, "person", "third", "edge")
	if _, err = store.Check(f.ctx, second); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("superseded candidate valid: %v", err)
	}
	if _, err = store.Check(f.ctx, third); err != nil {
		t.Fatal(err)
	}
	if len(media.closes) != 0 {
		t.Fatal("issuance closed RTC")
	}
	var slots int
	if err = f.admin.QueryRow(f.ctx, `SELECT count(*) FROM meeting_media_assignments WHERE meeting_id=$1`, id).Scan(&slots); err != nil || slots != 1 {
		t.Fatalf("slots=%d err=%v", slots, err)
	}
}

func TestMediaSessionsPostgresEndCancelsOpeningAndRetriesDelivery(t *testing.T) {
	f := newExpiryFixture(t)
	now := time.Now()
	id := f.add("account", "live", now, now, 0)
	media := &testMedia{rooms: map[string]mediaresource.Room{"origin": {}, "edge": {}, "edge2": {}}}
	store := NewSessionStore(f.runtime, media)
	req := f.candidate(id, "person", "opening", "edge")
	_ = f.candidate(id, "other", "other_session", "edge2")
	a, err := store.Claim(f.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Abort(context.Background())
	tx, err := f.runtime.Begin(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = updateMeetingState(f.ctx, tx, id, "ended", "", ""); err != nil {
		t.Fatal(err)
	}
	if err = tx.Rollback(f.ctx); err != nil {
		t.Fatal(err)
	}
	if err = a.Check(f.ctx); err != nil {
		t.Fatalf("rollback canceled attempt: %v", err)
	}
	tx, err = f.runtime.Begin(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = updateMeetingState(f.ctx, tx, id, "ended", "", ""); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(f.ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-a.Context().Done():
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	if err = a.Bind(f.ctx, "PA_late"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("late bind=%v", err)
	}
	if _, err = store.Check(f.ctx, req); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("ended token valid: %v", err)
	}
	if _, err = store.Claim(f.ctx, req); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("ended upgrade=%v", err)
	}
	media.endHook = func(context.Context, mediaCall) error { return context.DeadlineExceeded }
	deliverLifecycle(f.ctx, f.runtime, media)
	var count int
	if err = f.admin.QueryRow(f.ctx, `SELECT count(*) FROM meeting_lifecycle_deliveries WHERE meeting_id=$1 AND pending`, id).Scan(&count); err != nil || count != 3 {
		t.Fatalf("lost end intents: %d %v", count, err)
	}
	media.endHook = nil
	if err = a.Abort(f.ctx); err != nil {
		t.Fatalf("terminal fence failed to settle opener: %v", err)
	}
	f.exec(`UPDATE meeting_lifecycle_deliveries SET next_attempt_at=statement_timestamp() WHERE meeting_id=$1`, id)
	deliverLifecycle(f.ctx, f.runtime, media)
	if err = f.admin.QueryRow(f.ctx, `SELECT count(*) FROM meeting_lifecycle_deliveries WHERE meeting_id=$1`, id).Scan(&count); err != nil || count != 0 {
		t.Fatalf("acked delivery remains: %d %v", count, err)
	}
	before := len(media.ends)
	deliverLifecycle(f.ctx, f.runtime, media)
	if len(media.ends) != before {
		t.Fatal("delivered end recreated historical fanout")
	}
}

func TestMediaSessionsPostgresBoundProxyCrashHasOneRecoveryWindow(t *testing.T) {
	f := newExpiryFixture(t)
	now := time.Now()
	meeting := f.add("account", "live", now, now, 0)
	media := &testMedia{rooms: map[string]mediaresource.Room{"origin": {}}}
	store := NewSessionStore(f.runtime, media)
	request := f.candidate(meeting, "person", "bound_proxy_crash", "origin")
	attempt, err := store.Claim(f.ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if err = attempt.Bind(f.ctx, "PA_bound"); err != nil {
		t.Fatal(err)
	}
	attempt.cancel()
	<-attempt.done
	f.exec(`UPDATE meeting_media_sessions SET attempt_until=clock_timestamp()-interval '1 second' WHERE session_id=$1`, request.SessionID)
	if err = store.Reconcile(f.ctx); err != nil {
		t.Fatal(err)
	}
	request.Reconnect, request.SID = true, "PA_bound"
	if _, err = store.Check(f.ctx, request); err != nil {
		t.Fatalf("bound session lost recovery window after proxy crash: %v", err)
	}
	if len(media.closes) != 0 {
		t.Fatal("proxy crash immediately closed live RTC")
	}
	f.exec(`UPDATE meeting_media_sessions SET recovery_until=clock_timestamp()-interval '1 second' WHERE session_id=$1`, request.SessionID)
	if err = store.Reconcile(f.ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = store.Check(f.ctx, request); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("expired recovery was extended: %v", err)
	}
	if len(media.closes) != 1 || media.closes[0].sid != "PA_bound" {
		t.Fatalf("expired transport was not exactly closed: %v", media.closes)
	}
}

func TestMediaSessionsPostgresTokenExpiryDoesNotEndRunningTransport(t *testing.T) {
	f := newExpiryFixture(t)
	now := time.Now()
	id := f.add("account", "live", now, now, 0)
	media := &testMedia{rooms: map[string]mediaresource.Room{"edge": {}}}
	store := NewSessionStore(f.runtime, media)
	req := f.candidate(id, "person", "running", "edge")
	a, err := store.Claim(f.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Abort(context.Background())
	if err = a.Bind(f.ctx, "PA_running"); err != nil {
		t.Fatal(err)
	}
	f.exec(`UPDATE meeting_media_sessions SET expires_at=clock_timestamp()-interval '1 second' WHERE session_id=$1`, req.SessionID)
	if err = a.Check(f.ctx); err != nil {
		t.Fatalf("JWT expiry revoked active worker: %v", err)
	}
	if _, err = store.Check(f.ctx, req); err != nil {
		t.Fatalf("running assignment expired with JWT: %v", err)
	}
	if err = a.Finish(f.ctx); err != nil {
		t.Fatal(err)
	}
	if len(media.closes) != 0 {
		t.Fatal("ordinary WSS loss closed bound RTC")
	}
}
