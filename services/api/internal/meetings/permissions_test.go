package meetings

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestPermissionSyncProtocol(t *testing.T) {
	now := time.Date(2030, 1, 1, 0, 0, 0, 123, time.UTC)
	valid := `{"version":1,"node_id":"edge","meeting_id":"meeting","user_id":"student","join_id":"join","participant_sid":"PA_abc","issued_at":"` + now.Format(time.RFC3339Nano) + `","applied_revision":0}`
	for _, tc := range []struct {
		name, body string
		at         time.Time
		ok         bool
	}{
		{"valid", valid, now, true}, {"within freshness", valid, now.Add(time.Second - time.Nanosecond), true},
		{"expired", valid, now.Add(time.Second), false}, {"future", valid, now.Add(-time.Nanosecond), false},
		{"duplicate", strings.Replace(valid, `"version":1`, `"version":1,"version":1`, 1), now, false},
		{"case", strings.Replace(valid, `"version"`, `"Version"`, 1), now, false},
		{"null", strings.Replace(valid, `"applied_revision":0`, `"applied_revision":null`, 1), now, false},
		{"negative", strings.Replace(valid, `"applied_revision":0`, `"applied_revision":-1`, 1), now, false},
		{"wrong node", strings.Replace(valid, `"edge"`, `"origin"`, 1), now, false},
		{"service", strings.Replace(valid, `"student"`, `"bridge:edge"`, 1), now, false},
		{"missing join", strings.Replace(valid, `"join_id":"join",`, "", 1), now, false},
		{"bad sid", strings.Replace(valid, `"PA_abc"`, `"PA_a_b"`, 1), now, false},
		{"extra", strings.Replace(valid, `"version":1`, `"version":1,"allowed":true`, 1), now, false},
		{"oversize", valid + strings.Repeat(" ", 4096), now, false},
		{"trailing", valid + `{}`, now, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, ok := parsePermissionSync([]byte(tc.body), "edge", tc.at); ok != tc.ok {
				t.Fatalf("accepted=%v want %v", ok, tc.ok)
			}
		})
	}
}

type permissionQuery struct {
	row      pgx.Row
	args     []any
	deadline time.Time
}

func (db *permissionQuery) QueryRow(ctx context.Context, _ string, args ...any) pgx.Row {
	db.args = args
	db.deadline, _ = ctx.Deadline()
	return db.row
}

func TestPermissionSyncSnapshotAndFailure(t *testing.T) {
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	req := permissionSync{PermissionSnapshot: PermissionSnapshot{Version: 1, NodeID: "edge", MeetingID: "meeting", UserID: "student", JoinID: "join", ParticipantSID: "PA_abc", IssuedAt: now}, AppliedRevision: 3}
	for _, permissions := range []MediaPermissions{{}, {Microphone: true}, {Camera: true}, {Screen: true}, {Microphone: true, Camera: true, Screen: true}} {
		db := &permissionQuery{row: workflowRow{values: []any{int64(4), permissions.Microphone, permissions.Camera, permissions.Screen}}}
		snapshot, err := syncPermission(context.Background(), db, req, now)
		if err != nil || snapshot.Permissions != permissions || snapshot.Revision != 4 || snapshot.JoinID != "join" || snapshot.ParticipantSID != "PA_abc" || snapshot.NodeID != "edge" || snapshot.ExpiresAt.Sub(snapshot.IssuedAt) != 15*time.Second {
			t.Fatalf("snapshot=%+v err=%v", snapshot, err)
		}
		if db.args[3] != "join" || db.args[4] != "PA_abc" || db.args[6] != int64(3) {
			t.Fatalf("wrong confirmation identity: %v", db.args)
		}
		data, err := json.Marshal(snapshot)
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]any
		if err := json.Unmarshal(data, &fields); err != nil {
			t.Fatal(err)
		}
		if len(fields) != 10 || fields["revision"] != float64(4) {
			t.Fatalf("invalid snapshot: %s", data)
		}
	}
	for _, failure := range []error{pgx.ErrNoRows, errors.New("database unavailable")} {
		_, err := syncPermission(context.Background(), &permissionQuery{row: workflowRow{err: failure}}, req, now)
		if !errors.Is(err, failure) {
			t.Fatalf("lost failure distinction: %v", err)
		}
	}
}
