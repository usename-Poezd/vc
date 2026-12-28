package meetings

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"dipl/api/internal/identifier"
)

func TestAuthenticationAndValidation(t *testing.T) {
	for _, tc := range []struct {
		name, method, path, body string
		principal                Principal
		authErr                  error
		status                   int
	}{
		{"auth error", "GET", "/v1/meetings", "", Principal{UserID: "host", Organizer: true}, errors.New("private auth detail"), 401},
		{"missing user", "GET", "/v1/meetings", "", Principal{}, nil, 401},
		{"invalid invitation", "GET", "/v1/meetings", "", Principal{UserID: "guest", MeetingID: "bad.scope"}, nil, 401},

		{"invalid path", "GET", "/v1/meetings/bad.id", "", Principal{UserID: "host", Organizer: true}, nil, 400},
		{"viewer creation", "POST", "/v1/meetings", `{"title":"Lecture","scenario":"lecture"}`, Principal{UserID: "guest"}, nil, 403},
		{"unknown create property", "POST", "/v1/meetings", `{"title":"Lecture","owner_user_id":"guest"}`, Principal{UserID: "host", Organizer: true}, nil, 400},
		{"unknown scenario", "POST", "/v1/meetings", `{"title":"Lecture","scenario":"other"}`, Principal{UserID: "host", Organizer: true}, nil, 400},
		{"unknown mode", "POST", "/v1/meetings", `{"title":"Lecture","mode":"meeting"}`, Principal{UserID: "host", Organizer: true}, nil, 400},
		{"empty mode", "POST", "/v1/meetings", `{"title":"Lecture","mode":""}`, Principal{UserID: "host", Organizer: true}, nil, 400},
		{"null mode", "POST", "/v1/meetings", `{"title":"Lecture","mode":null}`, Principal{UserID: "host", Organizer: true}, nil, 400},
		{"number mode", "POST", "/v1/meetings", `{"title":"Lecture","mode":1}`, Principal{UserID: "host", Organizer: true}, nil, 400},
		{"empty title", "POST", "/v1/meetings", `{"title":""}`, Principal{UserID: "host", Organizer: true}, nil, 400},
		{"nul title", "POST", "/v1/meetings", `{"title":"a\u0000b"}`, Principal{UserID: "host", Organizer: true}, nil, 400},
		{"multiple values", "POST", "/v1/meetings", `{"title":"a"} {}`, Principal{UserID: "host", Organizer: true}, nil, 400},
		{"null create", "POST", "/v1/meetings", `null`, Principal{UserID: "host", Organizer: true}, nil, 400},
		{"oversized title", "POST", "/v1/meetings", `{"title":"` + strings.Repeat("я", 257) + `"}`, Principal{UserID: "host", Organizer: true}, nil, 400},
		{"oversized body", "POST", "/v1/meetings", `{"title":"` + strings.Repeat("a", 8193) + `"}`, Principal{UserID: "host", Organizer: true}, nil, 400},

		{"null join", "POST", "/v1/meetings/m/join", `null`, Principal{UserID: "guest", MeetingID: "m"}, nil, 400},
		{"array join", "POST", "/v1/meetings/m/join", `[]`, Principal{UserID: "guest", MeetingID: "m"}, nil, 400},
		{"string join", "POST", "/v1/meetings/m/join", `""`, Principal{UserID: "guest", MeetingID: "m"}, nil, 400},
		{"legacy role", "POST", "/v1/meetings/m/join", `{"role":"viewer"}`, Principal{UserID: "guest", MeetingID: "m"}, nil, 400},
		{"join permissions", "POST", "/v1/meetings/m/join", `{"permissions":{"microphone":true,"camera":true,"screen":true}}`, Principal{UserID: "guest", MeetingID: "m"}, nil, 400},
		{"null permissions", "POST", "/v1/meetings", `{"title":"Meeting","default_permissions":null}`, Principal{UserID: "host", Organizer: true}, nil, 400},
		{"incomplete permissions", "POST", "/v1/meetings", `{"title":"Meeting","default_permissions":{"microphone":false,"camera":false}}`, Principal{UserID: "host", Organizer: true}, nil, 400},
		{"null source", "POST", "/v1/meetings", `{"title":"Meeting","default_permissions":{"microphone":null,"camera":false,"screen":false}}`, Principal{UserID: "host", Organizer: true}, nil, 400},
		{"wrong source type", "POST", "/v1/meetings", `{"title":"Meeting","default_permissions":{"microphone":0,"camera":false,"screen":false}}`, Principal{UserID: "host", Organizer: true}, nil, 400},
		{"unknown source", "POST", "/v1/meetings", `{"title":"Meeting","default_permissions":{"microphone":false,"camera":false,"screen":false,"audio":true}}`, Principal{UserID: "host", Organizer: true}, nil, 400},
		{"join identity injection", "POST", "/v1/meetings/m/join", `{"user_id":"host"}`, Principal{UserID: "guest", MeetingID: "m"}, nil, 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := New(nil, nil, func(*http.Request) (Principal, error) { return tc.principal, tc.authErr }, nil, false)
			w := httptest.NewRecorder()
			r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			r.Header.Set("Content-Type", "application/json")

			h.ServeHTTP(w, r)

			if w.Code != tc.status {
				t.Fatalf("status = %d, want %d: %s", w.Code, tc.status, w.Body)
			}
			if strings.Contains(w.Body.String(), "private auth detail") {
				t.Fatal("authentication details leaked")
			}

			var response struct {
				Error     errorDetail `json:"error"`
				RequestID string      `json:"request_id"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil || response.Error.Code == "" || !identifier.Valid(response.RequestID) {
				t.Fatalf("invalid error response: %s", w.Body)
			}

			if tc.status == 401 && w.Header().Get("WWW-Authenticate") != "Bearer" {
				t.Fatal("missing Bearer challenge")
			}
		})
	}
}

func TestObsoleteRoomControlHTTPRoutesAreAbsent(t *testing.T) {
	h := New(nil, nil, func(*http.Request) (Principal, error) {
		t.Fatal("obsolete route authenticated a request")
		return Principal{}, nil
	}, nil, false)
	for _, route := range []struct{ method, path string }{
		{"POST", "/v1/meetings/meeting/audio"},
		{"GET", "/v1/meetings/meeting/participation"},
		{"PUT", "/v1/meetings/meeting/hand"},
		{"DELETE", "/v1/meetings/meeting/hand"},
		{"PATCH", "/v1/meetings/meeting/participants/student/permissions"},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(route.method, route.path, strings.NewReader(`{}`)))
		if w.Code != http.StatusNotFound {
			t.Fatalf("%s %s returned %d", route.method, route.path, w.Code)
		}
	}
}

func TestPageBoundaries(t *testing.T) {
	cursor := func(payload string) string { return base64.RawURLEncoding.EncodeToString([]byte(payload)) }

	for _, query := range []string{
		"limit=0", "limit=101", "limit=", "limit=1&limit=2", "limit=abc", "cursor=", "cursor=%%%",
		"cursor=" + cursor(`{"created_at":"2026-12-21T12:00:00Z","meeting_id":"bad.id"}`),
		"cursor=" + cursor(`{"created_at":"2026-12-21T12:00:00+01:00","meeting_id":"m"}`),
		"cursor=" + cursor(`{"created_at":"2026-12-21T12:00:00Z","meeting_id":"m","extra":1}`),
		"cursor=" + cursor(`{"created_at":"2026-12-21T12:00:00Z","meeting_id":"m"} {}`),
	} {
		t.Run(query, func(t *testing.T) {
			r := httptest.NewRequest("GET", "/v1/meetings?"+query, nil)

			if _, _, err := parsePage(r); err != invalidRequest {
				t.Fatalf("error = %v, want invalid_request", err)
			}
		})
	}

	for _, limit := range []string{"1", "100"} {
		r := httptest.NewRequest("GET", "/v1/meetings?limit="+limit+"&cursor="+cursor(`{"created_at":"2026-12-21T12:00:00.123456Z","meeting_id":"m"}`), nil)

		_, page, err := parsePage(r)
		want := time.Date(2026, 12, 21, 12, 0, 0, 123456000, time.UTC)
		if err != nil || page == nil || !page.CreatedAt.Equal(want) {
			t.Fatalf("valid boundary rejected: %v, %v", page, err)
		}
	}
}

func TestOwnershipAndLegacyAccess(t *testing.T) {
	owner := "host"

	for _, tc := range []struct {
		name       string
		owner      *string
		principal  Principal
		read, host bool
	}{
		{"owner", &owner, Principal{UserID: "host", Organizer: true}, true, true},
		{"other organizer", &owner, Principal{UserID: "other", Organizer: true}, false, false},
		{"uninvited viewer", &owner, Principal{UserID: "guest"}, false, false},
		{"wrong invitation", &owner, Principal{UserID: "guest", MeetingID: "other"}, false, false},
		{"invited viewer", &owner, Principal{UserID: "guest", MeetingID: "m"}, true, false},
		{"invited other organizer", &owner, Principal{UserID: "other", Organizer: true, MeetingID: "m"}, true, false},
		{"ownerless invited", nil, Principal{UserID: "guest", MeetingID: "m"}, false, false},
		{"ownerless organizer", nil, Principal{UserID: "host", Organizer: true, MeetingID: "m"}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := meeting{ID: "m", owner: tc.owner}

			if got := m.readable(tc.principal); got != tc.read {
				t.Fatalf("readable = %v, want %v", got, tc.read)
			}
			if got := m.host(tc.principal); got != tc.host {
				t.Fatalf("host = %v, want %v", got, tc.host)
			}
		})
	}
}

func TestLifecycleTransitions(t *testing.T) {
	for _, tc := range []struct {
		state, action, result string
		changed               bool
		err                   error
	}{
		{"scheduled", "start", "live", true, nil},
		{"live", "start", "live", false, nil},
		{"ended", "start", "", false, invalidState},
		{"cancelled", "start", "", false, invalidState},

		{"live", "end", "ended", true, nil},
		{"ended", "end", "ended", false, nil},
		{"scheduled", "end", "", false, invalidState},
		{"cancelled", "end", "", false, invalidState},

		{"scheduled", "cancel", "cancelled", true, nil},
		{"cancelled", "cancel", "cancelled", false, nil},
		{"live", "cancel", "", false, invalidState},
		{"ended", "cancel", "", false, invalidState},
	} {
		t.Run(tc.state+"/"+tc.action, func(t *testing.T) {
			result, changed, err := transition(tc.state, tc.action)
			if result != tc.result || changed != tc.changed || err != tc.err {
				t.Fatalf("got (%s, %v, %v), want (%s, %v, %v)", result, changed, err, tc.result, tc.changed, tc.err)
			}
		})
	}
}
