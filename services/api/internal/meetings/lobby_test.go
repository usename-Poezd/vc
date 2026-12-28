package meetings

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func lobbyTestHub(t *testing.T, verify func(string) (Principal, time.Time, error)) (*Lobby, *httptest.Server) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	l := &Lobby{ctx: ctx, cancel: cancel, verify: verify, available: true, clients: make(map[*lobbyClient]struct{}), owners: make(map[string]map[*lobbyClient]struct{}), meetings: make(map[string]map[*lobbyClient]struct{})}
	s := httptest.NewServer(l)
	t.Cleanup(func() { l.Close(); s.Close() })
	return l, s
}

func lobbyDial(t *testing.T, s *httptest.Server) *websocket.Conn {
	t.Helper()
	c, r, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(s.URL, "http")+"/v1/lobby", http.Header{"Origin": []string{s.URL}})
	if err != nil {
		if r != nil {
			r.Body.Close()
		}
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func lobbyAuth(t *testing.T, c *websocket.Conn, token string) {
	t.Helper()
	if err := c.WriteJSON(map[string]string{"type": "auth", "token": token}); err != nil {
		t.Fatal(err)
	}
	lobbyWant(t, c, lobbyEvent{Type: "sync"})
}

func lobbyWant(t *testing.T, c *websocket.Conn, want lobbyEvent) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(4 * time.Second))
	var got lobbyEvent
	if err := c.ReadJSON(&got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("event=%+v want=%+v", got, want)
	}
}

func lobbyClosed(t *testing.T, c *websocket.Conn, code int) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(7 * time.Second))
	_, _, err := c.ReadMessage()
	if !websocket.IsCloseError(err, code) {
		t.Fatalf("close=%v want=%d", err, code)
	}
}

func TestLobbyHandshake(t *testing.T) {
	_, s := lobbyTestHub(t, nil)
	for _, tc := range []struct {
		path    string
		origins []string
		status  int
	}{
		{"/v1/lobby", nil, 403},
		{"/v1/lobby", []string{"https://evil.example"}, 403},
		{"/v1/lobby", []string{s.URL, s.URL}, 403},
		{"/v1/lobby", []string{s.URL + "/"}, 403},
		{"/v1/lobby", []string{s.URL + "?"}, 403},
		{"/v1/lobby", []string{s.URL + "#"}, 403},
		{"/v1/lobby?token=secret", []string{s.URL}, 400},
		{"/v1/lobby?", []string{s.URL}, 400},
	} {
		c, r, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(s.URL, "http")+tc.path, http.Header{"Origin": tc.origins, "X-Forwarded-Host": []string{"evil.example"}})
		if c != nil {
			c.Close()
		}
		if err == nil || r == nil || r.StatusCode != tc.status {
			t.Fatalf("path=%s status=%v err=%v", tc.path, r, err)
		}
		r.Body.Close()
	}
	for _, tc := range []struct {
		host, origin string
		valid        bool
	}{
		{"example.test:443", "https://example.test:443", true},
		{"example.test", "http://example.test", false},
		{"example.test", "https://user@example.test", false},
		{"localhost:80", "http://localhost:80", true},
		{"[::1]:80", "http://[::1]:80", true},
		{"example.test", "https://example.test:443", false},
	} {
		r := httptest.NewRequest("GET", "/v1/lobby", nil)
		r.Host = tc.host
		r.Header.Set("Origin", tc.origin)
		if lobbyOrigin(r) != tc.valid {
			t.Fatalf("origin=%s", tc.origin)
		}
	}
}

func TestLobbyAuthenticationProtocolExpiryAndShutdown(t *testing.T) {
	verify := func(token string) (Principal, time.Time, error) {
		if token == "bad" {
			return Principal{}, time.Time{}, errors.New("invalid")
		}
		exp := time.Now().Add(time.Hour)
		if token == "expired" {
			exp = time.Now().Add(-time.Second)
		}
		if token == "short" {
			exp = time.Now().Add(80 * time.Millisecond)
		}
		return Principal{UserID: "guest", MeetingID: "meeting"}, exp, nil
	}
	for _, tc := range []struct {
		name, body string
		kind, code int
	}{
		{"invalid token", `{"type":"auth","token":"bad"}`, websocket.TextMessage, 4401},
		{"expired", `{"type":"auth","token":"expired"}`, websocket.TextMessage, 4401},
		{"duplicate", `{"type":"auth","token":"good","token":"bad"}`, websocket.TextMessage, 1008},
		{"role", `{"type":"auth","token":"good","organizer":true}`, websocket.TextMessage, 1008},
		{"null", `{"type":"auth","token":null}`, websocket.TextMessage, 1008},
		{"mixed", `{"type":"session","session_id":"ses_a","token":"good"}`, websocket.TextMessage, 1008},
		{"wrong frame", `{"type":"auth","session_id":"ses_a"}`, websocket.TextMessage, 1008},
		{"selector only", `{"type":"session","session_id":"ses_a"}`, websocket.TextMessage, 4401},
		{"binary", `{"type":"auth","token":"good"}`, websocket.BinaryMessage, 1008},
		{"large", strings.Repeat("x", 8193), websocket.TextMessage, 1009},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, s := lobbyTestHub(t, verify)
			c := lobbyDial(t, s)
			if err := c.WriteMessage(tc.kind, []byte(tc.body)); err != nil {
				t.Fatal(err)
			}
			lobbyClosed(t, c, tc.code)
		})
	}
	t.Run("auth deadline", func(t *testing.T) { _, s := lobbyTestHub(t, verify); lobbyClosed(t, lobbyDial(t, s), 1008) })
	t.Run("expiry", func(t *testing.T) {
		_, s := lobbyTestHub(t, verify)
		c := lobbyDial(t, s)
		lobbyAuth(t, c, "short")
		lobbyClosed(t, c, 4401)
	})
	t.Run("extra frame", func(t *testing.T) {
		_, s := lobbyTestHub(t, verify)
		c := lobbyDial(t, s)
		lobbyAuth(t, c, "good")
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{}`))
		lobbyClosed(t, c, 1008)
	})
	t.Run("no subscription before authentication", func(t *testing.T) {
		l, s := lobbyTestHub(t, verify)
		c := lobbyDial(t, s)
		owner := "owner"
		l.dispatch("state", meeting{ID: "meeting", owner: &owner, States: states{Meeting: "live"}})
		lobbyAuth(t, c, "good")
		l.Close()
		lobbyClosed(t, c, 1001)
	})
	t.Run("shutdown includes unauthenticated", func(t *testing.T) {
		l, s := lobbyTestHub(t, verify)
		a, b := lobbyDial(t, s), lobbyDial(t, s)
		lobbyAuth(t, a, "good")
		l.Close()
		lobbyClosed(t, a, 1001)
		lobbyClosed(t, b, 1001)
		l.mu.Lock()
		defer l.mu.Unlock()
		if len(l.clients) != 0 || len(l.owners) != 0 || len(l.meetings) != 0 {
			t.Fatal("subscriptions survived shutdown")
		}
	})
}

func TestLobbyVisibilityAndOrderedSync(t *testing.T) {
	principals := map[string]Principal{"host": {UserID: "owner", Organizer: true}, "guest": {UserID: "guest", MeetingID: "meeting"}, "other": {UserID: "other", Organizer: true}, "unscoped": {UserID: "unscoped"}}
	l, s := lobbyTestHub(t, func(token string) (Principal, time.Time, error) {
		return principals[token], time.Now().Add(time.Hour), nil
	})
	clients := make(map[string]*websocket.Conn)
	for token := range principals {
		c := lobbyDial(t, s)
		lobbyAuth(t, c, token)
		clients[token] = c
	}
	owner := "owner"
	m := meeting{ID: "meeting", owner: &owner, States: states{Meeting: "live"}}
	l.dispatch("state", m)
	for _, token := range []string{"host", "guest"} {
		lobbyWant(t, clients[token], lobbyEvent{Type: "state", MeetingID: "meeting", State: "live"})
	}
	l.dispatch("created", m)
	for _, token := range []string{"host", "guest"} {
		lobbyWant(t, clients[token], lobbyEvent{Type: "sync"})
	}
	m.owner = nil
	l.dispatch("state", m)
	// Close is an ordered barrier: an unauthorized frame before it fails this assertion.
	l.Close()
	for _, c := range clients {
		lobbyClosed(t, c, 1001)
	}
}

func TestLobbySlowClientQueue(t *testing.T) {
	// Keep the writer stopped until all 32 slots fill, using a real hijacked socket.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	l := &Lobby{ctx: ctx, cancel: cancel, clients: make(map[*lobbyClient]struct{}), owners: make(map[string]map[*lobbyClient]struct{}), meetings: make(map[string]map[*lobbyClient]struct{})}
	accepted := make(chan *lobbyClient, 1)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		c := &lobbyClient{conn: conn, principal: Principal{UserID: "guest", MeetingID: "meeting"}, expires: time.Now().Add(time.Hour), queue: make(chan lobbyEvent, 32), ready: make(chan struct{}), done: make(chan struct{})}
		l.mu.Lock()
		l.clients[c] = struct{}{}
		lobbyIndex(l.meetings, "meeting", c)
		l.mu.Unlock()
		accepted <- c
		<-c.done
		l.write(c)
		l.remove(c)
	}))
	defer s.Close()
	conn := lobbyDial(t, s)
	c := <-accepted
	owner := "owner"
	m := meeting{ID: "meeting", owner: &owner, States: states{Meeting: "live"}}
	for range 33 {
		l.dispatch("state", m)
	}
	lobbyClosed(t, conn, 1013)
	select {
	case <-c.done:
	default:
		t.Fatal("overflow did not disconnect")
	}
}

func TestLobbyUnavailableRejectsUpgrade(t *testing.T) {
	l, s := lobbyTestHub(t, nil)
	l.unavailable()
	c, r, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(s.URL, "http")+"/v1/lobby", http.Header{"Origin": []string{s.URL}})
	if c != nil {
		c.Close()
	}
	if err == nil || r == nil || r.StatusCode != 503 {
		t.Fatalf("upgrade=%v %v", r, err)
	}
	r.Body.Close()
}
