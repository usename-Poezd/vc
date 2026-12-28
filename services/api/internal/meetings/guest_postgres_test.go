package meetings

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestGuestPostgresAdmission(t *testing.T) {
	url := os.Getenv("TEST_PERMISSION_DATABASE_URL")
	if url == "" {
		t.Skip("requires explicitly supplied disposable migrated PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	id, other, ownerless := "guest_test_"+rand.Text(), "guest_other_"+rand.Text(), "guest_legacy_"+rand.Text()
	if _, err := tx.Exec(ctx, `INSERT INTO meetings(meeting_id,title,owner_user_id,default_camera) VALUES ($1,'Guest test','host',true),($2,'Other','other',false),($3,'Legacy',NULL,false)`, id, other, ownerless); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SET LOCAL ROLE api`); err != nil {
		t.Fatal(err)
	}
	placement := &admissionPlacement{node: "edge"}
	var principals []Principal
	h := &handler{db: admissionPostgresDB{tx}, placement: placement, issue: func(p Principal) (string, error) { principals = append(principals, p); return "signed-test-token", nil }}
	guest := func(meeting string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest("POST", "/", strings.NewReader(`{"display_name":" Анна "}`)).WithContext(ctx)
		r.SetPathValue("meeting_id", meeting)
		r.Header.Set("Authorization", "Bearer organizer-must-be-ignored")
		w := httptest.NewRecorder()
		h.guest(w, r)
		return w
	}
	request := func(op operation, p Principal, meeting, body string) *httptest.ResponseRecorder {
		t.Helper()
		h.authenticate = func(*http.Request) (Principal, error) { return p, nil }
		r := httptest.NewRequest("POST", "/", strings.NewReader(body)).WithContext(ctx)
		r.SetPathValue("meeting_id", meeting)
		w := httptest.NewRecorder()
		h.wrap(op)(w, r)
		return w
	}
	for range 2 {
		if w := guest(id); w.Code != 200 {
			t.Fatalf("guest=%d %s", w.Code, w.Body)
		}
	}
	if len(principals) != 2 || principals[0].UserID == principals[1].UserID {
		t.Fatal("same-name guests share identity")
	}
	p := principals[0]
	if p.Organizer || p.MeetingID != id || p.DisplayName != "Анна" {
		t.Fatalf("guest=%+v", p)
	}
	var count int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM meeting_participants WHERE meeting_id=$1`, id).Scan(&count); err != nil || count != 0 {
		t.Fatalf("issuance created admissions: %d %v", count, err)
	}
	if placement.starts != 0 || placement.joins != 0 {
		t.Fatal("issuance allocated SFU")
	}
	if w := request(h.join, p, id, `{}`); w.Code != 409 {
		t.Fatalf("scheduled join=%d", w.Code)
	}
	if w := guest(ownerless); w.Code != 404 {
		t.Fatalf("ownerless issuance=%d", w.Code)
	}
	if w := guest("missing_" + rand.Text()); w.Code != 404 {
		t.Fatalf("missing issuance=%d", w.Code)
	}
	if w := request(h.create, p, id, `{"title":"Injected"}`); w.Code != 403 {
		t.Fatalf("guest create=%d", w.Code)
	}
	for _, op := range []operation{h.get, h.join} {
		if w := request(op, p, other, `{}`); w.Code != 404 {
			t.Fatalf("foreign read/join=%d %s", w.Code, w.Body)
		}
	}
	for _, action := range []string{"start", "end", "cancel"} {
		if w := request(h.changeState(action), p, id, `{}`); w.Code != 403 {
			t.Fatalf("guest %s=%d", action, w.Code)
		}
	}
	host := Principal{UserID: "host", Organizer: true}
	if w := request(h.changeState("start"), host, id, `{}`); w.Code != 200 {
		t.Fatalf("start=%d %s", w.Code, w.Body)
	}
	if w := guest(id); w.Code != 200 {
		t.Fatalf("live issuance=%d %s", w.Code, w.Body)
	}
	roles := map[string]string{"origin": "origin", "edge": "edge"}
	var previous string
	for generation := int64(1); generation <= 2; generation++ {
		if w := request(h.join, p, id, `{}`); w.Code != 200 {
			t.Fatalf("join=%d %s", w.Code, w.Body)
		}
		var joinID string
		var stored *string
		if err := tx.QueryRow(ctx, `SELECT join_id,display_name FROM meeting_participants WHERE meeting_id=$1 AND user_id=$2`, id, p.UserID).Scan(&joinID, &stored); err != nil {
			t.Fatal(err)
		}
		if joinID == previous || stored == nil || *stored != "Анна" {
			t.Fatal("join failed to replace generation identity/name")
		}
		req := admissionRequest{Version: 1, MeetingID: id, UserID: p.UserID, NodeID: "edge", JoinID: joinID}
		a, err := readAdmission(ctx, tx, roles, req)
		if err != nil || a.Generation != generation || a.IsHost || a.DisplayName != "Анна" || a.DefaultPermissions != (MediaPermissions{Camera: true}) {
			t.Fatalf("admission=%+v err=%v", a, err)
		}
		if previous != "" {
			req.JoinID = previous
			if _, err := readAdmission(ctx, tx, roles, req); !errors.Is(err, pgx.ErrNoRows) {
				t.Fatal("stale join admitted")
			}
		}
		previous = joinID
	}
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM meeting_participants WHERE meeting_id=$1`, id).Scan(&count); err != nil || count != 1 {
		t.Fatalf("rejoin duplicated user: %d %v", count, err)
	}
	// A later personal pass for the same sub clears display-only metadata.
	personal := p
	personal.DisplayName = ""
	if w := request(h.join, personal, id, `{}`); w.Code != 200 {
		t.Fatalf("personal rejoin=%d %s", w.Code, w.Body)
	}
	var stored *string
	if err := tx.QueryRow(ctx, `SELECT display_name FROM meeting_participants WHERE meeting_id=$1 AND user_id=$2`, id, p.UserID).Scan(&stored); err != nil || stored != nil {
		t.Fatalf("name was not cleared: %v %v", stored, err)
	}
	// The second same-name guest is a distinct, non-host admission.
	if w := request(h.join, principals[1], id, `{}`); w.Code != 200 {
		t.Fatalf("second guest join=%d %s", w.Code, w.Body)
	}
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM meeting_participants WHERE meeting_id=$1 AND NOT is_host`, id).Scan(&count); err != nil || count != 2 {
		t.Fatalf("distinct guests=%d %v", count, err)
	}
	if w := request(h.changeState("end"), host, id, `{}`); w.Code != 200 {
		t.Fatalf("end=%d %s", w.Code, w.Body)
	}
	if w := guest(id); w.Code != 409 {
		t.Fatalf("ended issuance=%d %s", w.Code, w.Body)
	}
	// Simulate completed recording under the fixture administrator role.
	if _, err := tx.Exec(ctx, `RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE meetings SET manifest_key='recordings/' || meeting_id || '/manifest.json',media_key='recordings/' || meeting_id || '/recording.webm' WHERE meeting_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SET LOCAL ROLE api`); err != nil {
		t.Fatal(err)
	}
	for _, op := range []operation{h.get, h.list} {
		w := request(op, p, id, `{}`)
		if w.Code != 200 || strings.Contains(w.Body.String(), "recordings/") {
			t.Fatalf("recording privacy=%d %s", w.Code, w.Body)
		}
		var body map[string]json.RawMessage
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
	}
	if w := request(h.changeState("cancel"), Principal{UserID: "other", Organizer: true}, other, `{}`); w.Code != 200 {
		t.Fatalf("cancel=%d %s", w.Code, w.Body)
	}
	if w := guest(other); w.Code != 409 {
		t.Fatalf("cancelled issuance=%d %s", w.Code, w.Body)
	}
}
