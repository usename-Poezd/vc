package meetings

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestAdmissionProtocol(t *testing.T) {
	valid := `{"version":1,"node_id":"edge","meeting_id":"meeting","user_id":"student","join_id":"join"}`
	for _, tc := range []struct {
		name, body string
		ok         bool
	}{
		{"valid", valid, true},
		{"duplicate", strings.Replace(valid, `"version":1`, `"version":1,"version":1`, 1), false},
		{"case", strings.Replace(valid, `"version"`, `"Version"`, 1), false},
		{"null", strings.Replace(valid, `"join"`, `null`, 1), false},
		{"version", strings.Replace(valid, `"version":1`, `"version":2`, 1), false},
		{"fraction", strings.Replace(valid, `"version":1`, `"version":1.5`, 1), false},
		{"wrong node", strings.Replace(valid, `"edge"`, `"origin"`, 1), false},
		{"service", strings.Replace(valid, `"student"`, `"bridge:edge"`, 1), false},
		{"missing join", strings.Replace(valid, `,"join_id":"join"`, "", 1), false},
		{"extra", strings.Replace(valid, `"version":1`, `"version":1,"is_host":true`, 1), false},
		{"name injection", strings.Replace(valid, `"version":1`, `"version":1,"display_name":"Анна"`, 1), false},
		{"oversize", valid + strings.Repeat(" ", 4096), false},
		{"trailing", valid + `{}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, ok := parseAdmission([]byte(tc.body), "edge"); ok != tc.ok {
				t.Fatalf("accepted=%v want %v", ok, tc.ok)
			}
		})
	}
}

type admissionQuery struct {
	row  pgx.Row
	args []any
}

func (db *admissionQuery) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	db.args = args
	return db.row
}

func TestAdmissionSnapshotAndDependencyFailure(t *testing.T) {
	req := admissionRequest{Version: 1, NodeID: "edge", MeetingID: "meeting", UserID: "student", JoinID: "join"}
	roles := map[string]string{"edge": "edge", "origin": "origin"}
	for _, name := range []string{"", "Анна"} {
		for _, host := range []bool{false, true} {
			db := &admissionQuery{row: workflowRow{values: []any{"origin", int64(4), host, false, true, false, name}}}
			result, err := readAdmission(context.Background(), db, roles, req)
			if err != nil || result.DefaultPermissions != (MediaPermissions{Camera: true}) || result.Generation != 4 || result.IsHost != host || result.OriginID != "origin" || result.admissionRequest != req {
				t.Fatalf("admission=%+v err=%v", result, err)
			}
			if len(db.args) != 4 || db.args[0] != "meeting" || db.args[1] != "student" || db.args[2] != "join" || db.args[3] != "edge" {
				t.Fatalf("wrong admission identity: %v", db.args)
			}
			data, _ := json.Marshal(result)
			var fields map[string]any
			if err := json.Unmarshal(data, &fields); err != nil || fields["generation"] != float64(4) || fields["expires_at"] != nil || fields["participants"] != nil || fields["permissions"] != nil || fields["token"] != nil || fields["sid"] != nil || result.DisplayName != name || (name == "" && fields["display_name"] != nil) || (name != "" && fields["display_name"] != name) {
				t.Fatalf("invalid admission: %s", data)
			}
		}
	}
	for _, failure := range []error{pgx.ErrNoRows, errors.New("database unavailable")} {
		_, err := readAdmission(context.Background(), &admissionQuery{row: workflowRow{err: failure}}, roles, req)
		if !errors.Is(err, failure) {
			t.Fatalf("lost failure distinction: %v", err)
		}
	}
	for _, row := range [][]any{
		{"unknown", int64(1), false, false, false, false, ""},
		{"edge", int64(1), false, false, false, false, ""},
		{"origin", int64(0), false, false, false, false, ""},
	} {
		if _, err := readAdmission(context.Background(), &admissionQuery{row: workflowRow{values: row}}, roles, req); !errors.Is(err, pgx.ErrNoRows) {
			t.Fatal("accepted untrusted authority or invalid generation")
		}
	}
	if _, err := readAdmission(context.Background(), nil, map[string]string{}, req); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal("queried unconfigured node")
	}
}
