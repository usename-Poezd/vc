package meetings

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type permissionManagementTx struct {
	pgx.Tx
	meeting              meeting
	target               pgx.Row
	updateErr, commitErr error
	commits, writes      int
	source               string
	allowed              bool
	handExists           bool
}

func (tx *permissionManagementTx) QueryRow(_ context.Context, query string, args ...any) pgx.Row {
	if strings.HasPrefix(query, "SELECT "+meetingColumns) {
		return workflowMeetingRow(tx.meeting)
	}
	if strings.HasPrefix(query, "SELECT last_joined_node_id") {
		return tx.target
	}
	tx.writes++
	tx.source = args[2].(string)
	tx.allowed = args[3].(bool)
	permissions := MediaPermissions{Camera: true}
	switch tx.source {
	case "microphone":
		permissions.Microphone = tx.allowed
	case "camera":
		permissions.Camera = tx.allowed
	case "screen":
		permissions.Screen = tx.allowed
	}
	return workflowRow{values: []any{int64(4), permissions.Microphone, permissions.Camera, permissions.Screen}, err: tx.updateErr}
}
func (tx *permissionManagementTx) Exec(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
	if tx.handExists {
		return pgconn.NewCommandTag("UPDATE 1"), nil
	}
	return pgconn.NewCommandTag("UPDATE 0"), nil
}
func (tx *permissionManagementTx) Commit(context.Context) error   { tx.commits++; return tx.commitErr }
func (tx *permissionManagementTx) Rollback(context.Context) error { return nil }

type permissionManagementDB struct {
	meetingDB
	tx      *permissionManagementTx
	ackErr  error
	ackArgs []any
}

func (db *permissionManagementDB) BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error) {
	return db.tx, nil
}
func (db *permissionManagementDB) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	db.ackArgs = args
	return workflowRow{values: []any{true}, err: db.ackErr}
}

type permissionManagementPlacement struct {
	Placement
	tx       *permissionManagementTx
	calls    int
	snapshot PermissionSnapshot
	err      error
	t        *testing.T
}

func (p *permissionManagementPlacement) ApplyPermissions(_ context.Context, s PermissionSnapshot) error {
	p.calls++
	if p.tx.commits != 1 || p.tx.commitErr != nil {
		p.t.Fatal("sent before commit")
	}
	p.snapshot = s
	return p.err
}
func permissionManagementHandler(t *testing.T) (*handler, *permissionManagementDB, *permissionManagementPlacement) {
	owner := "host"
	node, join, sid := "edge", "join", "PA_abc"
	tx := &permissionManagementTx{meeting: meeting{ID: "meeting", owner: &owner, States: states{Meeting: "live"}}, target: workflowRow{values: []any{&node, &join, &sid, true}}}
	db := &permissionManagementDB{tx: tx}
	placement := &permissionManagementPlacement{tx: tx, t: t}
	return &handler{db: db, placement: placement}, db, placement
}
func permissionManagementRequest(h *handler, p Principal, target, body string) *httptest.ResponseRecorder {
	h.authenticate = func(*http.Request) (Principal, error) { return p, nil }
	r := httptest.NewRequest("PATCH", "/v1/meetings/meeting/participants/"+target+"/permissions", strings.NewReader(body))
	r.SetPathValue("meeting_id", "meeting")
	r.SetPathValue("user_id", target)
	w := httptest.NewRecorder()
	h.wrap(h.setPermission)(w, r)
	return w
}
func TestPermissionOwnerChangesAndAcknowledgment(t *testing.T) {
	for _, source := range []string{"microphone", "camera", "screen"} {
		for _, allowed := range []string{"true", "false"} {
			t.Run(source+allowed, func(t *testing.T) {
				h, db, p := permissionManagementHandler(t)
				w := permissionManagementRequest(h, Principal{UserID: "host", Organizer: true}, "student", `{"participant_sid":"PA_abc","source":"`+source+`","allowed":`+allowed+`}`)
				if w.Code != 204 || p.calls != 1 || db.tx.writes != 1 || db.tx.source != source || db.tx.allowed != (allowed == "true") {
					t.Fatalf("status=%d body=%s", w.Code, w.Body)
				}
				if p.snapshot.NodeID != "edge" || p.snapshot.UserID != "student" || p.snapshot.JoinID != "join" || p.snapshot.Revision != 4 || p.snapshot.ExpiresAt.Sub(p.snapshot.IssuedAt).Seconds() != 15 || len(db.ackArgs) != 6 || db.ackArgs[4] != "PA_abc" {
					t.Fatalf("wrong session or acknowledgment: %+v %v", p.snapshot, db.ackArgs)
				}
			})
		}
	}
}
func TestPermissionManagementFailures(t *testing.T) {
	failure := errors.New("dependency unavailable")
	for _, tc := range []struct {
		name      string
		configure func(*permissionManagementDB, *permissionManagementPlacement)
		principal Principal
		target    string
		status    int
	}{
		{"guest", nil, Principal{UserID: "student", MeetingID: "meeting"}, "other", 403},
		{"other organizer", nil, Principal{UserID: "other", Organizer: true, MeetingID: "meeting"}, "student", 403},
		{"self", nil, Principal{UserID: "host", Organizer: true}, "host", 403},
		{"invisible", nil, Principal{UserID: "outsider"}, "student", 404},
		{"ended", func(db *permissionManagementDB, _ *permissionManagementPlacement) {
			db.tx.meeting.States.Meeting = "ended"
		}, Principal{UserID: "host", Organizer: true}, "student", 409},
		{"missing", func(db *permissionManagementDB, _ *permissionManagementPlacement) {
			db.tx.target = workflowRow{err: pgx.ErrNoRows}
		}, Principal{UserID: "host", Organizer: true}, "student", 404},
		{"stale sid", func(db *permissionManagementDB, _ *permissionManagementPlacement) {
			node, join, sid := "edge", "join", "PA_new"
			db.tx.target = workflowRow{values: []any{&node, &join, &sid, true}}
		}, Principal{UserID: "host", Organizer: true}, "student", 409},
		{"expired presence", func(db *permissionManagementDB, _ *permissionManagementPlacement) {
			node, join, sid := "edge", "join", "PA_abc"
			db.tx.target = workflowRow{values: []any{&node, &join, &sid, false}}
		}, Principal{UserID: "host", Organizer: true}, "student", 409},
		{"before active", func(db *permissionManagementDB, _ *permissionManagementPlacement) {
			db.tx.target = workflowRow{values: []any{(*string)(nil), (*string)(nil), (*string)(nil), false}}
		}, Principal{UserID: "host", Organizer: true}, "student", 409},
		{"select failure", func(db *permissionManagementDB, _ *permissionManagementPlacement) {
			db.tx.target = workflowRow{err: failure}
		}, Principal{UserID: "host", Organizer: true}, "student", 503},
		{"update failure", func(db *permissionManagementDB, _ *permissionManagementPlacement) { db.tx.updateErr = failure }, Principal{UserID: "host", Organizer: true}, "student", 503},
		{"commit failure", func(db *permissionManagementDB, _ *permissionManagementPlacement) { db.tx.commitErr = failure }, Principal{UserID: "host", Organizer: true}, "student", 503},
		{"lost response", func(_ *permissionManagementDB, p *permissionManagementPlacement) { p.err = failure }, Principal{UserID: "host", Organizer: true}, "student", 202},
		{"changed session or revision", func(db *permissionManagementDB, _ *permissionManagementPlacement) { db.ackErr = pgx.ErrNoRows }, Principal{UserID: "host", Organizer: true}, "student", 409},
		{"lost acknowledgment write", func(db *permissionManagementDB, _ *permissionManagementPlacement) { db.ackErr = failure }, Principal{UserID: "host", Organizer: true}, "student", 202},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, db, p := permissionManagementHandler(t)
			if tc.configure != nil {
				tc.configure(db, p)
			}
			w := permissionManagementRequest(h, tc.principal, tc.target, `{"participant_sid":"PA_abc","source":"microphone","allowed":true}`)
			if w.Code != tc.status {
				t.Fatalf("status=%d want %d body=%s", w.Code, tc.status, w.Body)
			}
			if db.tx.commits == 0 && p.calls != 0 || db.tx.commitErr != nil && p.calls != 0 {
				t.Fatal("sent uncommitted command")
			}
			if w.Code == 202 && strings.TrimSpace(w.Body.String()) != `{"pending":true}` {
				t.Fatalf("wrong pending body: %s", w.Body)
			}
		})
	}
}
func TestPermissionManagementStrictInput(t *testing.T) {
	for _, body := range []string{`null`, `{}`, `{"participant_sid":"PA_abc","source":"microphone"}`, `{"participant_sid":"PA_abc","source":"microphone","allowed":null}`, `{"participant_sid":"PA_abc","source":"microphone","allowed":0}`, `{"participant_sid":"PA_abc","source":"audio","allowed":true}`, `{"participant_sid":"PA_a_b","source":"camera","allowed":true}`, `{"participant_sid":"PA_abc","source":"camera","allowed":true,"allowed":false}`, `{"participant_sid":"PA_abc","source":"camera","allowed":true,"node_id":"origin"}`, `{"participant_sid":"PA_abc","Source":"camera","allowed":true}`} {
		h, db, p := permissionManagementHandler(t)
		w := permissionManagementRequest(h, Principal{UserID: "host", Organizer: true}, "student", body)
		if w.Code != 400 || db.tx.commits != 0 || p.calls != 0 {
			t.Fatalf("invalid body accepted: %s status=%d", body, w.Code)
		}
	}
}
func TestPermissionHandsForEveryParticipant(t *testing.T) {
	for _, principal := range []Principal{{UserID: "host", Organizer: true}, {UserID: "student", MeetingID: "meeting"}} {
		for _, raised := range []bool{false, true} {
			for _, joined := range []bool{false, true} {
				h, db, _ := permissionManagementHandler(t)
				db.tx.handExists = joined
				w := workflowRequest(h, h.hand(raised), "", principal)
				want := 403
				if joined {
					want = 204
					if raised {
						want = 200
					}
				}
				if w.Code != want {
					t.Fatalf("raised=%v joined=%v status=%d body=%s", raised, joined, w.Code, w.Body)
				}
			}
		}
	}
}
