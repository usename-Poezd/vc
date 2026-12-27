package audio

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

func grantFields(now time.Time, sid string) map[string]any {
	now = now.UTC().Truncate(time.Second)
	return map[string]any{
		"version": 1, "node_id": "edge-1", "meeting_id": "meeting", "user_id": "alice",
		"participant_sid": sid, "issued_at": now.Format(time.RFC3339),
		"expires_at": now.Add(grantLifetime).Format(time.RFC3339),
	}
}

func busJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func testGrantBus() *Bus {
	return &Bus{node: "edge-1", grants: make(map[grantKey]*registration)}
}

func TestGrantValidation(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	valid := busJSON(t, grantFields(now, "PA_123abc"))
	if _, ok := parseGrant(valid, "edge-1", now); !ok {
		t.Fatal("valid grant rejected")
	}
	if _, ok := parseGrant(valid, "edge-1", now.Add(grantLifetime)); ok {
		t.Fatal("grant accepted at its expiry boundary")
	}
	cases := []struct {
		name string
		edit func(map[string]any)
	}{
		{"version", func(c map[string]any) { c["version"] = 2 }},
		{"fractional version", func(c map[string]any) { c["version"] = 1.5 }},
		{"node binding", func(c map[string]any) { c["node_id"] = "origin-1" }},
		{"meeting subject injection", func(c map[string]any) { c["meeting_id"] = "meeting.*" }},
		{"empty user", func(c map[string]any) { c["user_id"] = "" }},
		{"long user", func(c map[string]any) { c["user_id"] = strings.Repeat("a", 129) }},
		{"missing sid", func(c map[string]any) { delete(c, "participant_sid") }},
		{"track sid", func(c map[string]any) { c["participant_sid"] = "TR_123abc" }},
		{"empty sid suffix", func(c map[string]any) { c["participant_sid"] = "PA_" }},
		{"sid punctuation", func(c map[string]any) { c["participant_sid"] = "PA_123-abc" }},
		{"sid length", func(c map[string]any) { c["participant_sid"] = "PA_" + strings.Repeat("a", 126) }},
		{"future issue", func(c map[string]any) {
			c["issued_at"] = now.Add(time.Second).Format(time.RFC3339)
			c["expires_at"] = now.Add(16 * time.Second).Format(time.RFC3339)
		}},
		{"expired", func(c map[string]any) {
			c["issued_at"] = now.Add(-grantLifetime).Format(time.RFC3339)
			c["expires_at"] = now.Format(time.RFC3339)
		}},
		{"short lease", func(c map[string]any) { c["expires_at"] = now.Add(14 * time.Second).Format(time.RFC3339) }},
		{"long lease", func(c map[string]any) { c["expires_at"] = now.Add(16 * time.Second).Format(time.RFC3339) }},
		{"non UTC", func(c map[string]any) { c["issued_at"] = "2026-12-26T12:00:00+00:00" }},
		{"fractional seconds", func(c map[string]any) { c["issued_at"] = "2026-12-26T12:00:00.000Z" }},
		{"numeric time", func(c map[string]any) { c["issued_at"] = now.Unix() }},
		{"null", func(c map[string]any) { c["user_id"] = nil }},
		{"unknown field", func(c map[string]any) { c["source_token"] = "not-a-token" }},
		{"case variant", func(c map[string]any) { c["Version"] = c["version"]; delete(c, "version") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := grantFields(now, "PA_123abc")
			tc.edit(c)
			if _, ok := parseGrant(busJSON(t, c), "edge-1", now); ok {
				t.Fatal("invalid grant accepted")
			}
		})
	}
	for _, data := range [][]byte{
		[]byte("null"), []byte("[]"), append(append([]byte{}, valid...), valid...),
		[]byte(strings.Replace(string(valid), `"version":1`, `"version":1,"version":1`, 1)),
		[]byte(strings.Repeat(" ", 4097)),
	} {
		if _, ok := parseGrant(data, "edge-1", now); ok {
			t.Fatalf("malformed grant accepted: %s", data)
		}
	}
}

func TestGrantsAreSessionBoundIdempotentAndMonotonic(t *testing.T) {
	b := testGrantBus()
	defer b.Close()
	now := time.Now().UTC().Truncate(time.Second)
	calls := 0
	permit := true
	unregister := b.Register("meeting", "alice", "PA_old", func(issued, expires time.Time) bool {
		calls++
		if expires.Sub(issued) != grantLifetime {
			t.Error("callback received invalid lifetime")
		}
		return permit
	})
	old := busJSON(t, grantFields(now.Add(-2*time.Second), "PA_old"))
	if !b.acceptGrant(old, now) || !b.acceptGrant(old, now) || calls != 1 {
		t.Fatalf("retry was not idempotent: calls=%d", calls)
	}
	newer := busJSON(t, grantFields(now.Add(-time.Second), "PA_old"))
	if !b.acceptGrant(newer, now) || b.acceptGrant(old, now) || calls != 2 {
		t.Fatal("old grant rolled back a renewal")
	}
	current := busJSON(t, grantFields(now, "PA_old"))
	permit = false
	if b.acceptGrant(current, now) {
		t.Fatal("callback refusal acknowledged")
	}
	permit = true
	if !b.acceptGrant(current, now) || calls != 4 {
		t.Fatal("a refused grant poisoned its subsequent retry")
	}
	newCalls := 0
	newUnregister := b.Register("meeting", "alice", "PA_new", func(time.Time, time.Time) bool { newCalls++; return true })
	unregister()
	if b.acceptGrant(current, now) {
		t.Fatal("old session retained access after replacement")
	}
	newSession := busJSON(t, grantFields(now, "PA_new"))
	if !b.acceptGrant(newSession, now) || newCalls != 1 {
		t.Fatal("old unregister removed the new session")
	}
	newUnregister()
	newUnregister()
	if b.acceptGrant(newSession, now) {
		t.Fatal("unregistered session accepted")
	}
	b.Close()
	b.Register("meeting", "alice", "PA_new", func(time.Time, time.Time) bool { t.Error("closed bus called grant"); return true })()
	if b.acceptGrant(newSession, now) {
		t.Fatal("closed bus accepted a grant")
	}
}

func TestUnregisterWaitsForInFlightGrant(t *testing.T) {
	b := testGrantBus()
	defer b.Close()
	entered, release, granted, removed := make(chan struct{}), make(chan struct{}), make(chan bool, 1), make(chan struct{})
	unregister := b.Register("meeting", "alice", "PA_session", func(time.Time, time.Time) bool {
		close(entered)
		<-release
		return true
	})
	now := time.Now().UTC().Truncate(time.Second)
	data := busJSON(t, grantFields(now, "PA_session"))
	go func() { granted <- b.acceptGrant(data, now) }()
	awaitBus(t, entered)
	go func() { unregister(); close(removed) }()
	close(release)
	awaitBus(t, removed)
	if !<-granted || b.acceptGrant(data, now) {
		t.Fatal("grant remained effective after unregister returned")
	}
}

func TestConnectRejectsInvalidConfiguration(t *testing.T) {
	for _, c := range []struct{ node, endpoint, password, ca string }{
		{"edge.*", "nats://127.0.0.1:4222", "secret", ""},
		{"edge-1", "nats://127.0.0.1:4222", "", ""},
		{"edge-1", "nats://user:pass@127.0.0.1:4222", "secret", ""},
		{"edge-1", "nats://127.0.0.1:4222/", "secret", ""},
		{"edge-1", "nats://127.0.0.1:4222?", "secret", ""},
		{"edge-1", "nats://127.0.0.1:4222#fragment", "secret", ""},
		{"edge-1", "https://127.0.0.1:4222", "secret", ""},
		{"edge-1", "tls://127.0.0.1:4222", "secret", ""},
		{"edge-1", "nats://127.0.0.1:4222", "secret", "/unread/ca"},
	} {
		if b, err := Connect(c.node, c.endpoint, c.password, c.ca); err == nil {
			b.Close()
			t.Fatalf("invalid connection settings accepted: %+v", c)
		}
	}
}

func awaitBus(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for native audio operation")
	}
}

// The protocol integration tests use a real broker and the production-shaped
// Audio ACL, without adding a NATS server dependency to the LiveKit build.
func startGrantNATS(t *testing.T, port string) (string, func()) {
	t.Helper()
	binary, err := exec.LookPath("nats-server")
	if err != nil {
		t.Skip("NATS integration requires nats-server on PATH")
	}
	config := fmt.Sprintf(`listen: "127.0.0.1:%s"
authorization {
  users: [
    {user: "audio-edge-1", password: "secret", permissions: {
      publish: {allow: ["permissions.edge-1.sync"]}
      subscribe: {allow: ["audio.edge-1.grant", "permissions.edge-1.set", "_INBOX.permissions.edge-1.>"]}
      allow_responses: {max: 1, expires: "1s"}
    }},
    {user: "api", password: "secret", permissions: {
      publish: {allow: ["audio.edge-1.grant", "permissions.edge-1.set", "_INBOX.permissions.edge-1.>"]}
      subscribe: {allow: ["_INBOX.api.>", "permissions.edge-1.sync"]}
    }}
  ]
}
`, port)
	path := filepath.Join(t.TempDir(), "nats.conf")
	if err := os.WriteFile(path, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(binary, "-c", path)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited, ready := make(chan struct{}), make(chan string, 1)
	var processErr error
	go func() { processErr = cmd.Wait(); close(exited) }()
	var once sync.Once
	stop := func() { once.Do(func() { _ = cmd.Process.Kill(); <-exited }) }
	t.Cleanup(stop)
	go func() {
		scanner := bufio.NewScanner(stderr)
		for scanner.Scan() {
			if _, address, ok := strings.Cut(scanner.Text(), "Listening for client connections on "); ok {
				select {
				case ready <- "nats://" + strings.TrimSpace(address):
				default:
				}
			}
		}
	}()
	select {
	case endpoint := <-ready:
		return endpoint, stop
	case <-exited:
		t.Fatalf("NATS exited before listening: %v", processErr)
	case <-time.After(4 * time.Second):
		t.Fatal("NATS did not begin listening")
	}
	return "", stop
}

func apiGrantNATS(t *testing.T, endpoint string) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(endpoint, nats.UserInfo("api", "secret"), nats.CustomInboxPrefix("_INBOX.api"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	return nc
}

func grantResponse(t *testing.T, nc *nats.Conn, data []byte) string {
	t.Helper()
	msg, err := nc.Request("audio.edge-1.grant", data, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return string(msg.Data)
}

func drainGrantBus(t *testing.T, sender *nats.Conn, b *Bus) {
	t.Helper()
	if err := sender.FlushTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
	if err := b.nc.FlushTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	if err := b.nc.Barrier(func() { close(done) }); err != nil {
		t.Fatal(err)
	}
	awaitBus(t, done)
}

func TestBusNATSGrants(t *testing.T) {
	endpoint, _ := startGrantNATS(t, "-1")
	b, err := Connect("edge-1", endpoint, "secret", "")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	api := apiGrantNATS(t, endpoint)
	var calls atomic.Int32
	unregister := b.Register("meeting", "alice", "PA_session", func(time.Time, time.Time) bool { calls.Add(1); return true })
	data := busJSON(t, grantFields(time.Now(), "PA_session"))
	if err := api.Publish("audio.edge-1.grant", data); err != nil {
		t.Fatal(err)
	}
	drainGrantBus(t, api, b)
	if calls.Load() != 0 {
		t.Fatal("a non-request publish activated a grant")
	}
	for range 2 {
		if got := grantResponse(t, api, data); got != "ok" {
			t.Fatalf("accepted request response = %q", got)
		}
	}
	if calls.Load() != 1 {
		t.Fatal("network retry was not idempotent")
	}
	if got := grantResponse(t, api, busJSON(t, grantFields(time.Now(), "PA_other"))); got != "denied" {
		t.Fatalf("wrong-session request response = %q", got)
	}
	if got := grantResponse(t, api, []byte(`{}`)); got != "denied" {
		t.Fatalf("malformed request response = %q", got)
	}
	unregister()
	if got := grantResponse(t, api, data); got != "denied" {
		t.Fatalf("unregistered request response = %q", got)
	}
}

func TestBusReconnectDropsBufferedPublications(t *testing.T) {
	endpoint, stop := startGrantNATS(t, "-1")
	b, err := Connect("edge-1", endpoint, "secret", "")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	disconnected, reconnected := make(chan struct{}, 1), make(chan struct{}, 1)
	b.nc.SetDisconnectErrHandler(func(*nats.Conn, error) { disconnected <- struct{}{} })
	b.nc.SetReconnectHandler(func(*nats.Conn) { reconnected <- struct{}{} })
	stop()
	awaitBus(t, disconnected)
	if err := b.nc.Publish("permissions.edge-1.sync", []byte(`{"stale":true}`)); !errors.Is(err, nats.ErrReconnectBufExceeded) {
		t.Fatalf("disconnected publication was buffered: %v", err)
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	startGrantNATS(t, u.Port())
	awaitBus(t, reconnected)
	api := apiGrantNATS(t, endpoint)
	b.Register("meeting", "alice", "PA_session", func(time.Time, time.Time) bool { return true })
	if got := grantResponse(t, api, busJSON(t, grantFields(time.Now(), "PA_session"))); got != "ok" {
		t.Fatalf("grant subscription did not recover: %q", got)
	}
}
