package signaling

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dipl/api/internal/meetings"
	"dipl/api/internal/routing"
	"dipl/api/internal/tokens"
	"github.com/golang-jwt/jwt/v5"
	"github.com/gorilla/websocket"
)

type testRegistry struct {
	resource routing.Resource
	invalid  bool
}

func (r testRegistry) Resource(id string) (routing.Resource, bool) { return r.resource, id == "mr" }
func (r testRegistry) Resources() map[string]routing.Resource {
	return map[string]routing.Resource{"mr": r.resource}
}
func (r testRegistry) Validate(_ context.Context, meeting string, node routing.Node) error {
	if r.invalid || meeting != "meeting" || node.ID != "mr" || node.RootID != "root" || node.RootStartedAt != 1700000000.125 || node.BridgeSession != "cmd:instance" {
		return errors.New("private route rejected")
	}
	return nil
}

type testSessions struct {
	invalid bool
	claims  atomic.Int32
	checks  atomic.Int32
}

func (s *testSessions) Check(_ context.Context, r meetings.SessionRequest) (meetings.Session, error) {
	s.checks.Add(1)
	if s.invalid || r.SessionID != "session" || r.UserID != "user" || r.RootStartedAt != 1700000000.125 || r.TokenExpiresAt.IsZero() {
		return meetings.Session{}, errors.New("private session rejected")
	}
	return meetings.Session{Identity: meetings.JoinIdentity{Name: "User", DefaultMicrophone: true}}, nil
}
func (s *testSessions) Claim(context.Context, meetings.SessionRequest) (*meetings.Attempt, error) {
	s.claims.Add(1)
	return nil, errors.New("claim rejected")
}
func signalToken(t *testing.T, change func(jwt.MapClaims)) (tokens.LiveKitKey, string) {
	t.Helper()
	key := tokens.LiveKitKey{APIKey: "mr-key", Secret: []byte("secret")}
	c := jwt.MapClaims{"iss": key.APIKey, "sub": "user", "name": "User", "exp": time.Now().Add(time.Minute).Unix(), "attributes": map[string]any{"vks_session_id": "session", "vks_root_id": "root", "vks_root_started_at": "1700000000.125", "vks_bridge_session": "cmd:instance", "vks_is_host": "false", "vks_default_microphone": "true", "vks_default_camera": "false", "vks_default_screen": "false"}, "video": map[string]any{"room": "meeting", "roomJoin": true, "canSubscribe": true, "canPublish": false, "canPublishData": false, "canUpdateOwnMetadata": false}}
	if change != nil {
		change(c)
	}
	raw, err := jwt.NewWithClaims(jwt.SigningMethodHS256, c).SignedString(key.Secret)
	if err != nil {
		t.Fatal(err)
	}
	return key, raw
}
func newTestProxy(t *testing.T, registry testRegistry, sessions *testSessions, key tokens.LiveKitKey) *Proxy {
	t.Helper()
	p, err := New(registry, map[string]tokens.LiveKitKey{"mr": key}, &meetings.SessionStore{}, []string{"https://api.example"})
	if err != nil {
		t.Fatal(err)
	}
	p.sessions = sessions
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func TestValidateBothSDKPathsWithoutClaim(t *testing.T) {
	for _, path := range []string{"/rtc/validate", "/rtc/v1/validate"} {
		t.Run(path, func(t *testing.T) {
			key, raw := signalToken(t, nil)
			var hits atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				if r.URL.Path != path || r.URL.Query().Get("access_token") != "" || r.Header.Get("Authorization") != "Bearer "+raw || r.URL.Query().Get("sdk") != "js" {
					t.Error("private hop changed SDK path/parameters or exposed query bearer")
				}
				w.WriteHeader(200)
			}))
			defer upstream.Close()
			sessions := &testSessions{}
			p := newTestProxy(t, testRegistry{resource: routing.Resource{SignalingURL: upstream.URL}}, sessions, key)
			q := url.Values{"access_token": {raw}, "sdk": {"js"}}
			if strings.Contains(path, "/v1/") {
				q.Set("join_request", wrappedJoin(bytesField(1, intField(1, 1)), 0))
			}
			w := httptest.NewRecorder()
			p.ServeHTTP(w, httptest.NewRequest("GET", "/signal/mr"+path+"?"+q.Encode(), nil))
			if w.Code != 200 || hits.Load() != 1 || sessions.claims.Load() != 0 {
				t.Fatalf("status=%d hits=%d claims=%d", w.Code, hits.Load(), sessions.claims.Load())
			}
		})
	}
}

func TestRejectBeforeUpstreamAndSanitizeErrors(t *testing.T) {
	var hits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.Redirect(w, r, "https://private.example/?token=secret", 302)
	}))
	defer upstream.Close()
	for _, tc := range []struct {
		name, node           string
		change               func(jwt.MapClaims)
		sessionBad, routeBad bool
		auth                 []string
		want                 int
	}{
		{name: "expired", node: "mr", change: func(c jwt.MapClaims) { c["exp"] = 1 }, want: 401},
		{name: "wrong key", node: "mr", change: func(c jwt.MapClaims) { c["iss"] = "other" }, want: 401},
		{name: "wrong MR", node: "other", want: 404},
		{name: "stale session", node: "mr", sessionBad: true, want: 403},
		{name: "invalid bridge route", node: "mr", routeBad: true, want: 403},
		{name: "different Root process epoch", node: "mr", change: func(c jwt.MapClaims) { c["attributes"].(map[string]any)["vks_root_started_at"] = "1700000000.25" }, want: 403},
		{name: "missing Root process epoch", node: "mr", change: func(c jwt.MapClaims) { delete(c["attributes"].(map[string]any), "vks_root_started_at") }, want: 401},
		{name: "signed role mismatch", node: "mr", change: func(c jwt.MapClaims) { c["attributes"].(map[string]any)["vks_is_host"] = "true" }, want: 403},
		{name: "signed name mismatch", node: "mr", change: func(c jwt.MapClaims) { c["name"] = "Other" }, want: 403},
		{name: "dual credentials", node: "mr", auth: []string{"Bearer other"}, want: 401},
		{name: "duplicate auth", node: "mr", auth: []string{"Bearer other", "Bearer third"}, want: 401},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, raw := signalToken(t, tc.change)
			s := &testSessions{invalid: tc.sessionBad}
			p := newTestProxy(t, testRegistry{resource: routing.Resource{SignalingURL: upstream.URL}, invalid: tc.routeBad}, s, key)
			r := httptest.NewRequest("GET", "/signal/"+tc.node+"/rtc/validate?access_token="+url.QueryEscape(raw), nil)
			for _, v := range tc.auth {
				r.Header.Add("Authorization", v)
			}
			w := httptest.NewRecorder()
			p.ServeHTTP(w, r)
			if w.Code != tc.want || hits.Load() != 0 || s.claims.Load() != 0 {
				t.Fatalf("status=%d hits=%d claims=%d", w.Code, hits.Load(), s.claims.Load())
			}
			if strings.Contains(w.Body.String(), "private") || strings.Contains(w.Body.String(), raw) {
				t.Fatal("sensitive error reflected")
			}
		})
	}
	key, raw := signalToken(t, nil)
	p := newTestProxy(t, testRegistry{resource: routing.Resource{SignalingURL: upstream.URL}}, &testSessions{}, key)
	w := httptest.NewRecorder()
	p.ServeHTTP(w, httptest.NewRequest("GET", "/signal/mr/rtc/validate?access_token="+raw, nil))
	if w.Code != 403 || w.Header().Get("Location") != "" || strings.Contains(w.Body.String(), "private") || hits.Load() != 1 {
		t.Fatal("redirect escaped trusted resource")
	}
}

type fakeAttempt struct {
	mu      sync.Mutex
	sid     string
	bindErr bool
	aborts  int
}

func (a *fakeAttempt) Bind(_ context.Context, sid string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.bindErr {
		return errors.New("binding canceled")
	}
	a.sid = sid
	return nil
}
func (a *fakeAttempt) Check(context.Context) error { return nil }
func (a *fakeAttempt) Abort(context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.aborts++
	return nil
}
func websocketPair(t *testing.T) (*websocket.Conn, *websocket.Conn) {
	t.Helper()
	ready := make(chan *websocket.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		ready <- c
	}))
	t.Cleanup(server.Close)
	c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	select {
	case other := <-ready:
		t.Cleanup(func() { other.Close() })
		return c, other
	case <-time.After(time.Second):
		t.Fatal("socket upgrade timed out")
		return nil, nil
	}
}

func TestUpgradeAdmissionBothPathsAndOrigin(t *testing.T) {
	key, raw := signalToken(t, nil)
	for _, path := range []string{"/rtc", "/rtc/v1"} {
		for _, origin := range []string{"https://api.example", "https://untrusted.example"} {
			t.Run(path+origin, func(t *testing.T) {
				s := &testSessions{}
				p := newTestProxy(t, testRegistry{resource: routing.Resource{SignalingURL: "http://unused"}}, s, key)
				q := url.Values{"access_token": {raw}}
				if path == "/rtc/v1" {
					q.Set("join_request", wrappedJoin(bytesField(1, intField(1, 1)), 0))
				}
				r := httptest.NewRequest("GET", "/signal/mr"+path+"?"+q.Encode(), nil)
				r.Header.Set("Connection", "Upgrade")
				r.Header.Set("Upgrade", "websocket")
				r.Header.Set("Sec-WebSocket-Version", "13")
				r.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
				r.Header.Set("Origin", origin)
				w := httptest.NewRecorder()
				p.ServeHTTP(w, r)
				expectedStatus, expectedClaims := 409, int32(1)
				if origin != "https://api.example" {
					expectedStatus = 403
					expectedClaims = 0
				}
				if w.Code != expectedStatus || s.claims.Load() != expectedClaims {
					t.Fatalf("status=%d claims=%d", w.Code, s.claims.Load())
				}
			})
		}
	}
}

func TestRelayOrdinaryDisconnectPreservesRecoveryAndShutdownAborts(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		t.Run(map[bool]string{false: "WSS loss", true: "proxy shutdown"}[shutdown], func(t *testing.T) {
			client, downstream := websocketPair(t)
			upstream, server := websocketPair(t)
			key, raw := signalToken(t, nil)
			claims, err := key.VerifyHuman(raw)
			if err != nil {
				t.Fatal(err)
			}
			p := newTestProxy(t, testRegistry{resource: routing.Resource{SignalingURL: "http://unused"}}, &testSessions{}, key)
			attempt := &fakeAttempt{}
			ctx, cancel := context.WithCancel(p.ctx)
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				p.relay(ctx, cancel, downstream, upstream, attempt, "mr", claims, meetings.SessionRequest{})
			}()
			if err := server.WriteMessage(2, binaryJoin("PA_live", "user", "meeting")); err != nil {
				t.Fatal(err)
			}
			_ = client.SetReadDeadline(time.Now().Add(time.Second))
			if _, _, err := client.ReadMessage(); err != nil {
				t.Fatal(err)
			}
			if shutdown {
				p.cancel()
			} else {
				client.Close()
			}
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("relay workers leaked")
			}
			attempt.mu.Lock()
			defer attempt.mu.Unlock()
			if (attempt.aborts != 0) != shutdown {
				t.Fatalf("aborts=%d", attempt.aborts)
			}
			_ = server.SetReadDeadline(time.Now().Add(time.Second))
			if _, _, err := server.ReadMessage(); err == nil {
				t.Fatal("upstream left open")
			}
		})
	}
}

func TestRelayExactSIDBindingRefreshAndMigration(t *testing.T) {
	for _, tc := range []struct {
		name                                string
		kind                                int
		frame                               []byte
		resume, bindErr, denied, staleEpoch bool
	}{
		{name: "text join", kind: 1, frame: []byte(`{"join":{"room":{"name":"meeting"},"participant":{"sid":"PA_live","identity":"user"}}}`)},
		{name: "binary join", kind: 2, frame: binaryJoin("PA_live", "user", "meeting")},
		{name: "refresh changes Root epoch", kind: 2, frame: binaryJoin("PA_live", "user", "meeting"), staleEpoch: true},
		{name: "resume", kind: 2, frame: bytesField(19, nil), resume: true},
		{name: "mismatched user", kind: 2, frame: binaryJoin("PA_live", "other", "meeting"), denied: true},
		{name: "mismatched room", kind: 2, frame: binaryJoin("PA_live", "user", "other"), denied: true},
		{name: "mismatched resumed SID", kind: 2, frame: binaryJoin("PA_other", "user", "meeting"), resume: true, denied: true},
		{name: "bind canceled", kind: 2, frame: binaryJoin("PA_live", "user", "meeting"), bindErr: true, denied: true},
		{name: "room moved", kind: 2, frame: bytesField(24, bytesField(1, []byte("private"))), resume: true, denied: true},
		{name: "redirect", kind: 1, frame: []byte(`{"join":{"alternativeUrl":"wss://private"}}`), denied: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, downstream := websocketPair(t)
			upstream, server := websocketPair(t)
			key, raw := signalToken(t, nil)
			claims, err := key.VerifyHuman(raw)
			if err != nil {
				t.Fatal(err)
			}
			p := newTestProxy(t, testRegistry{resource: routing.Resource{SignalingURL: "http://unused"}}, &testSessions{}, key)
			attempt := &fakeAttempt{bindErr: tc.bindErr}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			req := meetings.SessionRequest{MeetingID: "meeting", UserID: "user", SessionID: "session", NodeID: "mr", RootID: "root", RootStartedAt: claims.RootStartedAt(), BridgeSession: "cmd:instance", Reconnect: tc.resume, TokenExpiresAt: claims.ExpiresAt.Time}
			if tc.resume {
				req.SID = "PA_live"
			}
			go func() { defer close(done); p.relay(ctx, cancel, downstream, upstream, attempt, "mr", claims, req) }()
			if err := server.WriteMessage(tc.kind, tc.frame); err != nil {
				t.Fatal(err)
			}
			_ = client.SetReadDeadline(time.Now().Add(time.Second))
			kind, body, readErr := client.ReadMessage()
			if tc.denied {
				if readErr == nil {
					t.Fatal("unsafe signaling reached browser")
				}
			} else {
				if readErr != nil || kind != tc.kind || string(body) != string(tc.frame) {
					t.Fatalf("frame changed: %d %q %v", kind, body, readErr)
				}
				offer := []byte(`{"offer":{"type":"offer","sdp":"v=0\\r\\n"}}`)
				if err := client.WriteMessage(websocket.TextMessage, offer); err != nil {
					t.Fatal(err)
				}
				_ = server.SetReadDeadline(time.Now().Add(time.Second))
				if kind, b, err := server.ReadMessage(); err != nil || kind != websocket.TextMessage || string(b) != string(offer) {
					t.Fatalf("client SDP not forwarded: %q %v", b, err)
				}
				// A valid refresh is forwarded only after checking the current session.
				_, refresh := signalToken(t, nil)
				if err := server.WriteMessage(2, bytesField(16, []byte(refresh))); err != nil {
					t.Fatal(err)
				}
				if _, _, err := client.ReadMessage(); err != nil {
					t.Fatalf("valid refresh rejected: %v", err)
				}
				// A signed refresh changing the session is not forwarded.
				_, stale := signalToken(t, func(c jwt.MapClaims) {
					if tc.staleEpoch {
						c["attributes"].(map[string]any)["vks_root_started_at"] = "1700000000.25"
					} else {
						c["attributes"].(map[string]any)["vks_session_id"] = "old"
					}
				})
				if err := server.WriteMessage(2, bytesField(16, []byte(stale))); err != nil {
					t.Fatal(err)
				}
				if _, _, err := client.ReadMessage(); err == nil {
					t.Fatal("stale refresh reached browser")
				}
			}
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("relay leaked after cancellation")
			}
			attempt.mu.Lock()
			defer attempt.mu.Unlock()
			if attempt.aborts != 1 {
				t.Fatal("unsafe connection did not request exact RTC abort")
			}
			if !tc.denied && !tc.resume && attempt.sid != "PA_live" {
				t.Fatal("join not bound to exact SID")
			}
		})
	}
}
