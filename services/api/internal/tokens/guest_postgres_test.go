package tokens

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"dipl/api/internal/meetings"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestGuestHTTPPostgresRoundTrip(t *testing.T) {
	databaseURL := os.Getenv("TEST_PERMISSION_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("requires explicitly supplied disposable migrated PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	id := "guest_jwt_" + rand.Text()
	if _, err := admin.Exec(ctx, `INSERT INTO meetings(meeting_id,title,owner_user_id) VALUES ($1,'Signed guest test','host')`, id); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := admin.Exec(context.Background(), `DELETE FROM meetings WHERE meeting_id=$1`, id); err != nil {
			t.Error(err)
		}
	}()
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.RuntimeParams["role"] = "api"
	runtime, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	key := AccessKey("signed guest HTTP test secret with enough bytes")
	h := meetings.New(runtime, nil, key.Authenticate, key.Issue, false)
	var previous meetings.Principal
	for range 2 {
		r := httptest.NewRequest("POST", "/v1/meetings/"+id+"/guest", strings.NewReader(`{"display_name":" Анна "}`)).WithContext(ctx)
		// Even a valid organizer pass cannot change the guest's role or identity.
		organizer, err := key.Issue(meetings.Principal{UserID: "host", Organizer: true})
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Authorization", "Bearer "+organizer)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		var session struct {
			Token string `json:"token"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &session); err != nil || w.Code != 200 {
			t.Fatalf("issuance=%d %s err=%v", w.Code, w.Body, err)
		}
		p, _, err := key.Verify(session.Token)
		if err != nil || p.Organizer || p.MeetingID != id || p.DisplayName != "Анна" || !strings.HasPrefix(p.UserID, "guest_") || p.UserID == previous.UserID {
			t.Fatalf("guest principal=%+v err=%v", p, err)
		}
		previous = p
		for _, tc := range []struct {
			method, path, body string
			status             int
		}{
			{"GET", "/v1/meetings/" + id, "", 200},
			{"GET", "/v1/meetings", "", 200},
			{"GET", "/v1/meetings/missing", "", 404},
			{"POST", "/v1/meetings", `{"title":"Injected"}`, 403},
			{"POST", "/v1/meetings/" + id + "/start", `{}`, 403},
			{"POST", "/v1/meetings/" + id + "/end", `{}`, 403},
			{"POST", "/v1/meetings/" + id + "/cancel", `{}`, 403},
			{"POST", "/v1/meetings/missing/join", `{}`, 404},
			{"POST", "/v1/meetings/" + id + "/join", `{}`, 409},
		} {
			r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)).WithContext(ctx)
			r.Header.Set("Authorization", "Bearer "+session.Token)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tc.status {
				t.Fatalf("%s %s=%d %s", tc.method, tc.path, w.Code, w.Body)
			}
		}
	}
	var count int
	if err := runtime.QueryRow(ctx, `SELECT count(*) FROM meeting_participants WHERE meeting_id=$1`, id).Scan(&count); err != nil || count != 0 {
		t.Fatalf("guest session created participants: %d %v", count, err)
	}
	for _, tc := range []struct{ method, path, body string }{
		{"GET", "/v1/meetings", ""}, {"POST", "/v1/meetings", `{"title":"Injected"}`},
		{"GET", "/v1/meetings/" + id, ""}, {"POST", "/v1/meetings/" + id + "/join", `{}`},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
		if w.Code != 401 {
			t.Fatalf("unauthenticated route %s %s=%d", tc.method, tc.path, w.Code)
		}
	}
}
