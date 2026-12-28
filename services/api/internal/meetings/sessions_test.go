package meetings

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestSessionOriginAndShape(t *testing.T) {
	h := New(nil, nil, nil, nil, true)
	for _, tc := range []struct {
		origin, body, path, media string
		status                    int
	}{
		{"", "{}", "", "application/json", 403},
		{"https://foreign.test", "{}", "", "application/json", 403},
		{"http://127.0.0.1", "{}", "", "application/json", 403},
		{"http://127.0.0.1:8080", "{}", "?x=1", "application/json", 400},
		{"http://127.0.0.1:8080", "{}", "?", "application/json", 400},
		{"http://127.0.0.1:8080", "{}", "", "", 400},
		{"http://127.0.0.1:8080", "{}", "", "text/plain", 400},
		{"http://127.0.0.1:8080", "null", "", "application/json", 400},
		{"http://127.0.0.1:8080", `{"session_id":"ses_any"}`, "", "application/json", 400},
		{"http://127.0.0.1:8080", "{}", "", "application/json; charset=utf-8", 200},
	} {
		r := browserRequestForTest("auth/session"+tc.path, tc.body)
		r.Header.Set("Origin", tc.origin)
		r.Header.Set("Content-Type", tc.media)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.status || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("origin=%q path=%s got %d", tc.origin, tc.path, w.Code)
		}
		if tc.status == 200 {
			var info map[string]any
			if json.Unmarshal(w.Body.Bytes(), &info) != nil || len(info) != 3 || info["account"] != nil || info["anonymous"] != nil || info["allow_anonymous_meetings"] != true {
				t.Fatal("wrong empty browser state")
			}
		}
	}
	r := httptest.NewRequest("POST", "http://example.test/v1/auth/session", strings.NewReader("{}"))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Origin", "http://example.test")
	r.Header.Set("X-Forwarded-Host", "localhost")
	r.Header.Set("X-Forwarded-Proto", "https")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 403 {
		t.Fatal("trusted forwarded origin")
	}
}

func TestSessionCookieScopeAndLogout(t *testing.T) {
	for _, tc := range []struct {
		origin, name, path string
		secure             bool
	}{
		{"https://example.test", "__Host-vks_account", "/", true},
		{"https://localhost", "__Host-vks_account", "/", true},
		{"http://localhost:80", "vks_account_local", "/v1/", false},
		{"http://[::1]:8080", "vks_account_local", "/v1/", false},
	} {
		r := httptest.NewRequest("POST", "/v1/auth/logout", strings.NewReader("{}"))
		r.Host = strings.Split(tc.origin, "//")[1]
		r.Header.Set("Origin", tc.origin)
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set(sessionHeader, "ses_revoked")
		w := httptest.NewRecorder()
		New(nil, nil, nil, nil, false).ServeHTTP(w, r)
		cookies := w.Result().Cookies()
		if w.Code != 204 || len(cookies) != 1 {
			t.Fatalf("logout status %d", w.Code)
		}
		c := cookies[0]
		if c.Name != tc.name || c.Path != tc.path || !c.HttpOnly || c.Secure != tc.secure || c.Domain != "" || c.SameSite != http.SameSiteStrictMode || c.MaxAge >= 0 {
			t.Fatal("unsafe cookie scope or failed deletion")
		}
	}
}

func TestSessionNeverFallsBackToBearer(t *testing.T) {
	h := New(nil, nil, func(*http.Request) (Principal, error) { t.Fatal("attempted fallback"); return Principal{}, nil }, nil, true)
	for _, mode := range []string{"bearer", "duplicate", "cookie", "remote", "missing", "origin"} {
		r := browserRequestForTest("meetings", "{}")
		r.Header.Set(sessionHeader, "ses_selected")
		cookie := sessionCookie(r, "account")
		newSecret(cookie)
		want := 401
		switch mode {
		case "bearer":
			r.Header.Set("Authorization", "Bearer ignored")
		case "duplicate":
			r.Header.Add(sessionHeader, "ses_selected")
		case "cookie":
			r.AddCookie(cookie)
			r.AddCookie(cookie)
		case "remote":
			r.Host = "remote.test"
			r.Header.Set("Origin", "https://remote.test")
			r.AddCookie(cookie)
		case "origin":
			r.AddCookie(cookie)
			r.Header.Del("Origin")
			want = 403
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s: status=%d", mode, w.Code)
		}
	}
}

func TestSessionDatabaseOutage(t *testing.T) {
	db, err := pgxpool.New(t.Context(), "host=127.0.0.1 sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	db.Close()
	r := browserRequestForTest("auth/session", "{}")
	cookie := sessionCookie(r, "owner")
	newSecret(cookie)
	r.AddCookie(cookie)
	w := httptest.NewRecorder()
	New(db, nil, nil, nil, true).ServeHTTP(w, r)
	if w.Code != 503 || !strings.Contains(w.Body.String(), "dependency_unavailable") {
		t.Fatal("failed restoration reported as signed out")
	}
	l, s := lobbyTestHub(t, nil)
	l.db = db
	c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(s.URL, "http")+"/v1/lobby", http.Header{"Origin": {s.URL}, "Cookie": r.Header.Values("Cookie")})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.WriteJSON(map[string]string{"type": "session", "session_id": "ses_test"}); err != nil {
		t.Fatal(err)
	}
	lobbyClosed(t, c, 1013)
}
