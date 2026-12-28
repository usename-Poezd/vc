package meetings

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"dipl/api/internal/identifier"
	"github.com/jackc/pgx/v5"
)

type guestDB struct {
	meetingDB
	m   meeting
	err error
}

func (db *guestDB) QueryRow(context.Context, string, ...any) pgx.Row {
	if db.err != nil {
		return workflowRow{err: db.err}
	}
	return workflowMeetingRow(db.m)
}
func (db *guestDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return &guestRows{m: db.m}, db.err
}

type guestRows struct {
	pgx.Rows
	m    meeting
	read bool
}

func (r *guestRows) Next() bool {
	if r.read {
		return false
	}
	r.read = true
	return true
}
func (r *guestRows) Scan(dest ...any) error { return workflowMeetingRow(r.m).Scan(dest...) }
func (*guestRows) Err() error               { return nil }
func (*guestRows) Close()                   {}

func guestRequest(h *handler, id, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", "/v1/meetings/"+id+"/guest", strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer ignored-organizer-token")
	r.SetPathValue("meeting_id", id)
	w := httptest.NewRecorder()
	h.guest(w, r)
	return w
}

func TestNormalizeDisplayNameWhitespace(t *testing.T) {
	for _, tc := range []struct{ input, want string }{
		{"\u0085 Анна \u0085", "Анна"},
		{"\u00a0Анна\u2003", "Анна"},
		{"\ufeffАнна\ufeff", "\ufeffАнна\ufeff"},
		{"е\u0301", "е\u0301"},
	} {
		got, err := NormalizeDisplayName(tc.input)
		if err != nil || got != tc.want {
			t.Fatalf("normalize %q=%q err=%v", tc.input, got, err)
		}
	}
	if _, err := NormalizeDisplayName("a\u0085b"); err == nil {
		t.Fatal("embedded control accepted")
	}
	if _, err := NormalizeDisplayName(string([]byte{0xff})); err == nil {
		t.Fatal("invalid UTF-8 accepted")
	}
}

func TestGuestSessionValidation(t *testing.T) {
	for _, body := range []string{
		`{}`, `null`, `[]`, `{"display_name":null}`, `{"display_name":1}`,
		`{"Display_Name":"Анна"}`, `{"display_name":"Анна","display_name":"Оля"}`,
		`{"display_name":"Анна","organizer":true}`, `{"display_name":"Анна","user_id":"host"}`,
		`{"display_name":"Анна","meeting_id":"other"}`, `{"display_name":"Анна","permissions":{}}`,
		`{"display_name":""}`, `{"display_name":"   "}`, `{"display_name":"` + strings.Repeat("я", 65) + `"}`,
		`{"display_name":"a\u0000b"}`, `{"display_name":"a\nb"}`, `{"display_name":"a\u007fb"}`,
		`{"display_name":"a\u2028b"}`, `{"display_name":"a\u2029b"}`, `{"display_name":"a\u061cb"}`,
		`{"display_name":"a\u200eb"}`, `{"display_name":"a\u200fb"}`, `{"display_name":"a\u202eb"}`,
		`{"display_name":"a\u2066b"}`, `{"display_name":"a\u2069b"}`, `{"display_name":"Анна"} {}`,
	} {
		t.Run(body, func(t *testing.T) {
			// No database or signer: malformed input must not reach either dependency.
			w := guestRequest(&handler{}, "meeting", body)
			if w.Code != 400 || !strings.Contains(w.Body.String(), `"code":"invalid_request"`) {
				t.Fatalf("status=%d body=%s", w.Code, w.Body)
			}
		})
	}
	w := guestRequest(&handler{}, "bad.id", `{"display_name":"Анна"}`)
	if w.Code != 400 {
		t.Fatalf("invalid ID status=%d", w.Code)
	}
	public := New(nil, nil, func(*http.Request) (Principal, error) {
		t.Fatal("public endpoint authenticated")
		return Principal{}, nil
	}, nil, false)
	w = httptest.NewRecorder()
	public.ServeHTTP(w, httptest.NewRequest("POST", "/v1/meetings/meeting/guest", strings.NewReader(`null`)))
	if w.Code != 400 {
		t.Fatalf("public route=%d", w.Code)
	}
}

func TestGuestSessionIssuanceAndFailures(t *testing.T) {
	owner := "host"
	for _, state := range []string{"scheduled", "live"} {
		db := &guestDB{m: meeting{ID: "meeting", owner: &owner, States: states{Meeting: state}}}
		var issued []Principal
		h := &handler{db: db, issue: func(p Principal) (string, error) { issued = append(issued, p); return "signed-token", nil }}
		for range 2 {
			w := guestRequest(h, "meeting", `{"display_name":" Анна "}`)
			if w.Code != 200 || w.Header().Get("Cache-Control") != "no-store" || strings.TrimSpace(w.Body.String()) != `{"token":"signed-token"}` {
				t.Fatalf("status=%d body=%s", w.Code, w.Body)
			}
		}
		if issued[0].UserID == issued[1].UserID {
			t.Fatal("same-name guests share identity")
		}
		for _, p := range issued {
			if !identifier.Valid(p.UserID) || !strings.HasPrefix(p.UserID, "guest_") || p.MeetingID != "meeting" || p.Organizer || p.DisplayName != "Анна" {
				t.Fatalf("principal=%+v", p)
			}
		}
		w := guestRequest(h, "meeting", `{"display_name":"`+strings.Repeat("я", 64)+`"}`)
		if w.Code != 200 {
			t.Fatalf("64 Unicode characters rejected: %s", w.Body)
		}
	}
	for _, tc := range []struct {
		state  string
		owner  *string
		err    error
		status int
	}{
		{"ended", &owner, nil, 409}, {"cancelled", &owner, nil, 409}, {"scheduled", nil, nil, 404},
		{"", nil, pgx.ErrNoRows, 404}, {"", nil, errors.New("private SQL detail"), 503},
	} {
		h := &handler{db: &guestDB{m: meeting{ID: "meeting", owner: tc.owner, States: states{Meeting: tc.state}}, err: tc.err}, issue: func(Principal) (string, error) { t.Fatal("signed inaccessible meeting"); return "", nil }}
		w := guestRequest(h, "meeting", `{"display_name":"Анна"}`)
		if w.Code != tc.status || strings.Contains(w.Body.String(), "private") {
			t.Fatalf("status=%d body=%s", w.Code, w.Body)
		}
	}
	h := &handler{db: &guestDB{m: meeting{ID: "meeting", owner: &owner, States: states{Meeting: "live"}}}, issue: func(Principal) (string, error) { return "", errors.New("private signing detail") }}
	w := guestRequest(h, "meeting", `{"display_name":"Анна"}`)
	if w.Code != 503 || strings.Contains(w.Body.String(), "private") {
		t.Fatalf("signing error=%d %s", w.Code, w.Body)
	}
}

func TestGuestScopeAndRecordingPrivacy(t *testing.T) {
	p := Principal{UserID: "guest_random", MeetingID: "meeting", DisplayName: "Анна"}
	for _, action := range []string{"start", "end", "cancel"} {
		h, tx, placement := workflowHandler("live")
		w := workflowRequest(h, h.changeState(action), `{}`, p)
		if w.Code != 403 || tx.commits != 0 || placement.joinCalls != 0 {
			t.Fatalf("guest %s=%d", action, w.Code)
		}
	}
	h, _, _ := workflowHandler("live")
	if w := workflowRequest(h, h.create, `{"title":"Meeting"}`, p); w.Code != 403 {
		t.Fatalf("guest create=%d", w.Code)
	}
	p.MeetingID = "other"
	// get reads directly, unlike join's transaction.
	h.db = &guestDB{m: meeting{ID: "meeting", owner: h.db.(*workflowDB).tx.meeting.owner}}
	if w := workflowRequest(h, h.get, `{}`, p); w.Code != 404 {
		t.Fatalf("foreign get=%d %s", w.Code, w.Body)
	}
	h, _, _ = workflowHandler("live")
	if w := workflowRequest(h, h.join, `{}`, p); w.Code != 404 {
		t.Fatalf("foreign join=%d", w.Code)
	}
	owner, key := "host", "recording/private"
	for _, name := range []string{"", "Анна"} {
		p = Principal{UserID: "guest_random", MeetingID: "meeting", DisplayName: name}
		h = &handler{db: &guestDB{m: meeting{ID: "meeting", owner: &owner, ManifestKey: &key, MediaKey: &key}}}
		for _, op := range []operation{h.get, h.list} {
			w := workflowRequest(h, op, `{}`, p)
			if w.Code != 200 {
				t.Fatalf("read=%d %s", w.Code, w.Body)
			}
			var value map[string]json.RawMessage
			if err := json.Unmarshal(w.Body.Bytes(), &value); err != nil {
				t.Fatal(err)
			}
			if name != "" && (strings.Contains(w.Body.String(), key) || !strings.Contains(w.Body.String(), `"manifest_key":null`) || !strings.Contains(w.Body.String(), `"media_key":null`)) {
				t.Fatal("guest sees recording keys")
			}
			if name == "" && !strings.Contains(w.Body.String(), key) {
				t.Fatal("legacy invitation lost recording keys")
			}
		}
	}
}
