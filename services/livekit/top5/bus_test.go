package audio

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"math"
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
	return &Bus{node: "edge-1", grants: make(map[grantKey]*registration), rooms: make(map[string]*Levels)}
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

func TestLevelSnapshotValidation(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	valid := func(at time.Time) []byte { return busJSON(t, levelSnapshot{at, map[string]float32{"alice": 0.6}}) }
	for _, age := range []time.Duration{0, levelTTL - time.Nanosecond, -100 * time.Millisecond} {
		if _, ok := parseLevels(valid(now.Add(-age)), now); !ok {
			t.Fatalf("valid age %s rejected", age)
		}
	}
	for _, age := range []time.Duration{levelTTL, levelTTL + time.Nanosecond, -100*time.Millisecond - time.Nanosecond} {
		if _, ok := parseLevels(valid(now.Add(-age)), now); ok {
			t.Fatalf("invalid age %s accepted", age)
		}
	}
	for _, active := range []string{
		`null`, `[]`, `{"alice":null}`, `{"alice":0}`, `{"alice":-0.1}`, `{"alice":1.01}`,
		`{"alice":1e100}`, `{"alice":"0.5"}`, `{"alice":0.4,"alice":0.8}`, `{"invalid.user":0.5}`,
	} {
		data := []byte(fmt.Sprintf(`{"at":%q,"active":%s}`, now.Format(time.RFC3339Nano), active))
		if _, ok := parseLevels(data, now); ok {
			t.Fatalf("invalid active object accepted: %s", active)
		}
	}
	for _, data := range []string{
		`null`, `{}`, `{"at":"2026-12-26T12:00:00Z"}`, `{"at":"2026-12-26T12:00:00Z","active":{},"extra":1}`,
		`{"at":"2026-12-26T12:00:00+00:00","active":{}}`,
		`{"at":"2026-12-26T12:00:00Z","active":{},"active":{}}`,
		`{"At":"2026-12-26T12:00:00Z","active":{}}`, string(valid(now)) + `{}`, strings.Repeat(" ", 64<<10+1),
	} {
		if _, ok := parseLevels([]byte(data), now); ok {
			t.Fatal("malformed snapshot accepted")
		}
	}
	if _, ok := parseLevels(busJSON(t, levelSnapshot{now, map[string]float32{}}), now); ok {
		t.Fatal("empty snapshot violates the audio-levels contract")
	}
}

func TestRemoteLevelsRespectBridgeOrderingClearsAndTTL(t *testing.T) {
	b := testGrantBus()
	l := &Levels{bus: b}
	now := time.Now().UTC()
	l.accept("origin-1", levelSnapshot{now, map[string]float32{"alice": 0.8}}, now)
	l.accept("edge-2", levelSnapshot{now.Add(time.Millisecond), map[string]float32{"alice": 0.3}}, now)
	if l.Remote("alice", "origin-1") != 0.8 || l.Remote("alice", "edge-2") != 0.3 || l.Remote("alice", "edge-1") != 0.3 {
		t.Fatal("levels were attributed to the wrong bridge, or wildcard chose strength rather than recency")
	}
	if l.Remote("alice", "bridge:origin-1") != 0 || l.Remote("missing", "edge-1") != 0 {
		t.Fatal("unknown bridge/user inherited a level")
	}
	l.accept("edge-2", levelSnapshot{now.Add(-time.Millisecond), map[string]float32{"alice": 0.9}}, now)
	if l.Remote("alice", "edge-2") != 0.3 {
		t.Fatal("older snapshot replaced a newer one")
	}
	l.accept("edge-2", levelSnapshot{now.Add(2 * time.Millisecond), map[string]float32{"bob": 0.6}}, now)
	if l.Remote("alice", "edge-2") != 0 || l.Remote("alice", "edge-1") != 0.8 {
		t.Fatal("replacement snapshot retained an absent author, or erased another bridge's author")
	}
	// No timer/callback is allowed to be necessary for expiry on the read path.
	l.remote.Store(&remoteLevels{
		byBridge:  map[string]levelSnapshot{"origin-1": {At: now.Add(-time.Second), Active: map[string]float32{"alice": 1}}},
		anyBridge: map[string]levelReading{"alice": {at: now.Add(-time.Second), level: 1}},
	})
	if l.Remote("alice", "origin-1") != 0 || l.Remote("alice", "edge-1") != 0 {
		t.Fatal("expired cached snapshot survived without new traffic")
	}
	l.closed.Store(true)
	l.accept("origin-1", levelSnapshot{now, map[string]float32{"alice": 1}}, now)
	if l.Remote("alice", "origin-1") != 0 {
		t.Fatal("closed room retained a usable snapshot")
	}
}

func TestLocalMeasurementsDoNotRenewThemselves(t *testing.T) {
	l := &Levels{local: make(map[string]levelReading)}
	l.Local("alice", 0.5)
	l.Local("bad.user", 1)
	l.Local("alice", float32(math.NaN()))
	l.Local("alice", float32(math.Inf(1)))
	l.Local("alice", -1)
	l.Local("alice", 2)
	now := time.Now().UTC()
	first := l.snapshot(now)
	if len(first.Active) != 1 || first.Active["alice"] != 0.5 || first.At.After(now) {
		t.Fatal("local level validation or measurement timestamp failed")
	}
	next := l.snapshot(now.Add(200 * time.Millisecond))
	if !next.At.Equal(first.At) || next.Active["alice"] != 0.5 {
		t.Fatal("publishing renewed a measurement without an RTC update")
	}
	if snap := l.snapshot(first.At.Add(levelTTL)); len(snap.Active) != 0 {
		t.Fatal("stale local measurement was republished beyond its TTL")
	}
	l.Local("alice", 0.8)
	l.Local("alice", 0)
	if snap := l.snapshot(time.Now()); len(snap.Active) != 0 {
		t.Fatal("explicit silence retained an active measurement")
	}
	l.closed.Store(true)
	l.Local("alice", 1)
	if len(l.local) != 0 {
		t.Fatal("closed room accepted local levels")
	}
}

func TestLevelsDoNotCrossRoomOrTrustOwnReports(t *testing.T) {
	b := testGrantBus()
	l := &Levels{bus: b}
	b.rooms["meeting"] = l
	data := busJSON(t, levelSnapshot{time.Now().UTC(), map[string]float32{"alice": 0.8}})
	for _, subject := range []string{"audio-levels.edge-1.meeting", "audio-levels.origin-1.other", "audio-levels.origin-1.meeting.extra", "other.origin-1.meeting"} {
		b.handleLevels(&nats.Msg{Subject: subject, Data: data})
	}
	if l.Remote("alice", "origin-1") != 0 {
		t.Fatal("unrelated or local snapshot was accepted")
	}
	b.handleLevels(&nats.Msg{Subject: "audio-levels.origin-1.meeting", Data: data})
	if l.Remote("alice", "origin-1") != 0.8 {
		t.Fatal("the intended remote room did not receive its snapshot")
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
      publish: {allow: ["audio-levels.edge-1.*"]}
      subscribe: {allow: ["audio.edge-1.grant", "audio-levels.*.*"]}
      allow_responses: {max: 1, expires: "1s"}
    }},
    {user: "api", password: "secret", permissions: {
      publish: {allow: ["audio.edge-1.grant", "audio-levels.origin-1.*"]}
      subscribe: {allow: ["_INBOX.api.>", "audio-levels.edge-1.*"]}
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

func TestBusNATSGrantsAndBackgroundLevels(t *testing.T) {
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

	sub, err := api.SubscribeSync("audio-levels.edge-1.meeting")
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	if err := api.FlushTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
	levels := b.Levels("meeting")
	levels.Local("local", 0.7)
	msg, err := sub.NextMsg(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, ok := parseLevels(msg.Data, time.Now())
	if !ok || snapshot.Active["local"] != 0.7 {
		t.Fatalf("background did not publish the measured local level: %s", msg.Data)
	}
	if err := api.Publish("audio-levels.origin-1.meeting", busJSON(t, levelSnapshot{time.Now().UTC(), map[string]float32{"remote": 0.8}})); err != nil {
		t.Fatal(err)
	}
	drainGrantBus(t, api, b)
	if levels.Remote("remote", "origin-1") != 0.8 {
		t.Fatal("remote level did not cross the broker")
	}
	levels.Close()
	if levels.Remote("remote", "origin-1") != 0 {
		t.Fatal("closed room retained its remote level")
	}
	replacement := b.Levels("meeting")
	defer replacement.Close()
	if replacement.Remote("remote", "origin-1") != 0 {
		t.Fatal("a new room inherited an old room's cached measurement")
	}
	third := b.Levels("meeting")
	defer third.Close()
	replacement.Close()
	if third == replacement || third.closed.Load() {
		t.Fatal("a recreated room shared its retired Levels instance")
	}
	if err := api.Publish("audio-levels.origin-1.meeting", busJSON(t, levelSnapshot{time.Now().UTC(), map[string]float32{"remote": 0.6}})); err != nil {
		t.Fatal(err)
	}
	drainGrantBus(t, api, b)
	if third.Remote("remote", "origin-1") != 0.6 {
		t.Fatal("old Close detached the replacement room's levels")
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
	if err := b.nc.Publish("audio-levels.edge-1.meeting", []byte(`{"stale":true}`)); !errors.Is(err, nats.ErrReconnectBufExceeded) {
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
