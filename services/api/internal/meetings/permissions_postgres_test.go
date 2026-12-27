package meetings

import (
	"context"
	"crypto/rand"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// This opt-in test only uses the explicitly supplied disposable migrated database.
// Every fixture and runtime write is rolled back, including HTTP transaction commits.
type permissionPostgresDB struct{ pgx.Tx }

func (db permissionPostgresDB) BeginTx(ctx context.Context, _ pgx.TxOptions) (pgx.Tx, error) {
	return db.Tx.Begin(ctx)
}

type permissionPostgresPlacement struct {
	Placement
	err      error
	onApply  func(PermissionSnapshot)
	snapshot PermissionSnapshot
}

func (p *permissionPostgresPlacement) ApplyPermissions(_ context.Context, s PermissionSnapshot) error {
	p.snapshot = s
	if p.onApply != nil {
		p.onApply(s)
	}
	return p.err
}

func TestPermissionPostgresSessionsAndOwnerControls(t *testing.T) {
	url := os.Getenv("TEST_PERMISSION_DATABASE_URL")
	if url == "" {
		t.Skip("requires explicitly supplied disposable migrated PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal("cannot connect to disposable permission database")
	}
	defer conn.Close(context.Background())
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	id := "permission_" + rand.Text()
	if _, err := tx.Exec(ctx, `INSERT INTO meetings(meeting_id,title,owner_user_id,meeting_state,default_camera) VALUES ($1,'Permission test','host','live',true)`, id); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SET LOCAL ROLE api`); err != nil {
		t.Fatal(err)
	}
	join := func(user, joinID string, host bool) {
		t.Helper()
		if err := insertParticipant(ctx, tx, id, user, "edge", joinID, host); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	req := permissionSync{PermissionSnapshot: PermissionSnapshot{Version: 1, NodeID: "edge", MeetingID: id, UserID: "student", JoinID: "first", ParticipantSID: "PA_first", IssuedAt: now}}
	if _, err := syncPermission(ctx, tx, req, now); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("unjoined sync: %v", err)
	}
	join("host", "hostjoin", true)
	join("student", "first", false)
	hostReq := permissionSync{PermissionSnapshot: PermissionSnapshot{Version: 1, NodeID: "edge", MeetingID: id, UserID: "host", JoinID: "hostjoin", ParticipantSID: "PA_host", IssuedAt: now}}
	hostSnapshot, err := syncPermission(ctx, tx, hostReq, now)
	if err != nil || hostSnapshot.Permissions != (MediaPermissions{Microphone: true, Camera: true, Screen: true}) {
		t.Fatalf("owner permissions: %+v %v", hostSnapshot, err)
	}
	snapshot, err := syncPermission(ctx, tx, req, now)
	if err != nil || snapshot.Permissions != (MediaPermissions{Camera: true}) || snapshot.Revision != 1 {
		t.Fatalf("initial defaults: %+v %v", snapshot, err)
	}
	revision := func() (int64, int64) {
		t.Helper()
		var desired, applied int64
		if err := tx.QueryRow(ctx, `SELECT permission_revision,applied_revision FROM meeting_participants WHERE meeting_id=$1 AND user_id='student'`, id).Scan(&desired, &applied); err != nil {
			t.Fatal(err)
		}
		return desired, applied
	}
	if _, applied := revision(); applied != 0 {
		t.Fatal("first SID was marked applied")
	}
	req.AppliedRevision = 1
	req.IssuedAt = req.IssuedAt.Add(time.Microsecond)
	if _, err := syncPermission(ctx, tx, req, now); err != nil {
		t.Fatal(err)
	}
	if _, applied := revision(); applied != 1 {
		t.Fatal("confirmed revision not retained")
	}
	req.AppliedRevision = 0
	req.IssuedAt = req.IssuedAt.Add(time.Microsecond)
	if _, err := syncPermission(ctx, tx, req, now); err != nil {
		t.Fatal(err)
	}
	if _, applied := revision(); applied != 1 {
		t.Fatal("late applied revision rolled back")
	}
	bad := req
	bad.AppliedRevision = 2
	if _, err := syncPermission(ctx, tx, bad, now); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal("accepted future applied revision")
	}
	bad = req
	bad.IssuedAt = now.Add(-time.Second)
	if _, err := syncPermission(ctx, tx, bad, now); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal("accepted stale presence")
	}
	for _, mutate := range []func(*permissionSync){func(r *permissionSync) { r.JoinID = "old" }, func(r *permissionSync) { r.NodeID = "origin" }, func(r *permissionSync) { r.MeetingID = "other" }} {
		bad = req
		mutate(&bad)
		if _, err := syncPermission(ctx, tx, bad, now); !errors.Is(err, pgx.ErrNoRows) {
			t.Fatal("accepted foreign session")
		}
	}
	req.ParticipantSID = "PA_second"
	req.AppliedRevision = 1
	req.IssuedAt = req.IssuedAt.Add(time.Microsecond)
	if _, err := syncPermission(ctx, tx, req, now); err != nil {
		t.Fatal(err)
	}
	if _, applied := revision(); applied != 0 {
		t.Fatal("replacement SID inherited acknowledgment")
	}
	placement := &permissionPostgresPlacement{}
	h := &handler{db: permissionPostgresDB{tx}, placement: placement, authenticate: func(*http.Request) (Principal, error) { return Principal{UserID: "host", Organizer: true}, nil }}
	change := func(sid, source string, allowed bool) int {
		t.Helper()
		value := "false"
		if allowed {
			value = "true"
		}
		r := httptest.NewRequest("PATCH", "/", strings.NewReader(`{"participant_sid":"`+sid+`","source":"`+source+`","allowed":`+value+`}`))
		r.SetPathValue("meeting_id", id)
		r.SetPathValue("user_id", "student")
		w := httptest.NewRecorder()
		h.wrap(h.setPermission)(w, r)
		return w.Code
	}
	if status := change("PA_first", "microphone", true); status != 409 {
		t.Fatalf("old SID status=%d", status)
	}
	if status := change(req.ParticipantSID, "camera", false); status != 204 {
		t.Fatalf("revoke status=%d", status)
	}
	desired, applied := revision()
	if desired != 2 || applied != 2 || placement.snapshot.Permissions.Camera {
		t.Fatalf("revoke revision %d/%d snapshot=%+v", desired, applied, placement.snapshot)
	}
	if status := change(req.ParticipantSID, "camera", false); status != 204 {
		t.Fatalf("repeat revoke status=%d", status)
	}
	if desired, _ := revision(); desired != 2 {
		t.Fatal("idempotent update advanced revision")
	}
	placement.err = errors.New("lost ok")
	if status := change(req.ParticipantSID, "microphone", true); status != 202 {
		t.Fatalf("lost reply status=%d", status)
	}
	desired, applied = revision()
	if desired != 3 || applied != 2 {
		t.Fatalf("pending revisions %d/%d", desired, applied)
	}
	req.AppliedRevision = 3
	req.IssuedAt = time.Now().UTC().Truncate(time.Microsecond)
	snapshot, err = syncPermission(ctx, tx, req, time.Now())
	if err != nil || !snapshot.Permissions.Microphone || snapshot.Permissions.Camera {
		t.Fatalf("pending recovery: %+v %v", snapshot, err)
	}
	if _, applied := revision(); applied != 3 {
		t.Fatal("sync did not confirm desired revision")
	}
	if err := updateParticipantHand(ctx, tx, id, "student", true); err != nil {
		t.Fatal(err)
	}
	owner := "host"
	m := meeting{ID: id, owner: &owner}
	participation, err := readParticipation(ctx, tx, m, Principal{UserID: "host", Organizer: true})
	if err != nil || participation.Participants == nil || len(*participation.Participants) != 1 || len(participation.RaisedHands) != 1 {
		t.Fatalf("silent Edge participant absent: %+v %v", participation, err)
	}
	join("student", "second", false)
	var mic, camera *bool
	var sid *string
	var hand bool
	if err := tx.QueryRow(ctx, `SELECT microphone,camera,participant_sid,hand_raised FROM meeting_participants WHERE meeting_id=$1 AND user_id='student'`, id).Scan(&mic, &camera, &sid, &hand); err != nil {
		t.Fatal(err)
	}
	if mic != nil || camera == nil || *camera || sid != nil || hand {
		t.Fatal("manual rejoin did not preserve denial/reset grant, hand, SID")
	}
	bad = req
	bad.IssuedAt = time.Now().UTC()
	if _, err := syncPermission(ctx, tx, bad, time.Now()); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal("old join remained valid")
	}
	req.JoinID = "second"
	req.ParticipantSID = "PA_third"
	req.AppliedRevision = 0
	req.IssuedAt = time.Now().UTC()
	snapshot, err = syncPermission(ctx, tx, req, time.Now())
	if err != nil || snapshot.Permissions != (MediaPermissions{}) {
		t.Fatalf("rejoin permissions: %+v %v", snapshot, err)
	}
	placement.err = nil
	if status := change(req.ParticipantSID, "camera", true); status != 204 {
		t.Fatalf("clear denial status=%d", status)
	}
	join("student", "third", false)
	req.JoinID = "third"
	req.ParticipantSID = "PA_fourth"
	req.IssuedAt = time.Now().UTC()
	snapshot, err = syncPermission(ctx, tx, req, time.Now())
	if err != nil || snapshot.Permissions != (MediaPermissions{Camera: true}) {
		t.Fatalf("default after clearing denial: %+v %v", snapshot, err)
	}
	// A later committed revision must not be acknowledged by an older command's ok.
	placement.onApply = func(s PermissionSnapshot) {
		_, err := tx.Exec(ctx, `UPDATE meeting_participants SET microphone=false,
			permission_revision=permission_revision+1 WHERE meeting_id=$1 AND user_id='student'`, id)
		if err != nil {
			t.Fatal(err)
		}
	}
	if status := change(req.ParticipantSID, "microphone", true); status != 409 {
		t.Fatalf("superseded revision status=%d", status)
	}
	if desired, applied := revision(); applied >= desired {
		t.Fatal("late ok acknowledged a newer revocation")
	}
	placement.onApply = nil
	req.IssuedAt = time.Now().UTC()
	snapshot, err = syncPermission(ctx, tx, req, time.Now())
	if err != nil || snapshot.Permissions.Microphone {
		t.Fatalf("late ok restored revoked source: %+v %v", snapshot, err)
	}

	// A replacement manual entry during delivery also invalidates the old ack.
	placement.onApply = func(s PermissionSnapshot) { join("student", "replacement", false) }
	if status := change(req.ParticipantSID, "screen", true); status != 409 {
		t.Fatalf("replaced join status=%d", status)
	}
	placement.onApply = nil
	req.JoinID = "replacement"
	req.ParticipantSID = "PA_replacement"
	req.IssuedAt = time.Now().UTC()
	if _, err := syncPermission(ctx, tx, req, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := updateParticipantHand(ctx, tx, id, "student", true); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE meeting_participants SET last_seen_at=statement_timestamp()-interval '16 seconds' WHERE meeting_id=$1 AND user_id='student'`, id); err != nil {
		t.Fatal(err)
	}
	participation, err = readParticipation(ctx, tx, m, Principal{UserID: "host", Organizer: true})
	if err != nil || len(*participation.Participants) != 0 || len(participation.RaisedHands) != 0 {
		t.Fatal("expired participant still visible")
	}
	if status := change(req.ParticipantSID, "camera", false); status != 409 {
		t.Fatalf("expired presence status=%d", status)
	}
	if _, err := tx.Exec(ctx, `UPDATE meetings SET meeting_state='ended' WHERE meeting_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	req.IssuedAt = time.Now().UTC()
	if _, err := syncPermission(ctx, tx, req, time.Now()); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal("ended meeting synchronized")
	}
}
