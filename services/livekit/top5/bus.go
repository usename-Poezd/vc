package audio

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
)

const (
	levelTTL      = 500 * time.Millisecond
	levelInterval = 100 * time.Millisecond
	grantLifetime = 15 * time.Second
)

type grantKey struct{ meeting, user string }

type registration struct {
	mu      sync.Mutex
	sid     string
	grant   func(time.Time, time.Time) bool
	issued  time.Time
	active  bool
	granted bool
}

// Bus uses the Audio account: only this node's grants and level publications,
// all nodes' level subscriptions, and one ACL-authorized response per request.
// Neither grants nor measurements are buffered through a reconnect.
type Bus struct {
	nc   *nats.Conn
	node string

	mu      sync.Mutex
	closed  bool
	grants  map[grantKey]*registration
	rooms   map[string]*Levels
	workers sync.WaitGroup
}

// ValidID accepts one bounded room, user, or node identifier, not a subject path.
func ValidID(s string) bool {
	if len(s) == 0 || len(s) > 128 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func participantSID(s string) bool {
	if len(s) <= 3 || len(s) > 128 || !strings.HasPrefix(s, "PA_") {
		return false
	}
	for i := 3; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9') {
			return false
		}
	}
	return true
}

// Connect does not retry an unsuccessful initial connection. Once connected it
// reconnects indefinitely; stale Core messages must never be replayed later.
func Connect(node, endpoint, password, ca string) (*Bus, error) {
	u, err := url.Parse(endpoint)
	if !ValidID(node) || password == "" || err != nil || u.Hostname() == "" || u.User != nil ||
		u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Opaque != "" {
		return nil, errors.New("invalid native audio NATS settings")
	}
	user := "audio-" + node
	opts := []nats.Option{
		nats.Name(user), nats.UserInfo(user, password), nats.NoEcho(),
		nats.MaxReconnects(-1), nats.ReconnectBufSize(-1), nats.ReconnectWait(time.Second),
		nats.Timeout(2 * time.Second), nats.PingInterval(2 * time.Second), nats.MaxPingsOutstanding(2),
	}
	if u.Scheme == "tls" && ca != "" {
		opts = append(opts, nats.RootCAs(ca))
	} else if u.Scheme != "nats" || ca != "" {
		return nil, errors.New("inconsistent native audio NATS TLS settings")
	}
	nc, err := nats.Connect(u.String(), opts...)
	if err != nil {
		return nil, err
	}
	b := &Bus{nc: nc, node: node, grants: make(map[grantKey]*registration), rooms: make(map[string]*Levels)}
	if _, err = nc.Subscribe("audio."+node+".grant", b.handleGrant); err == nil {
		_, err = nc.Subscribe("audio-levels.*.*", b.handleLevels)
	}
	if err == nil {
		err = nc.FlushTimeout(2 * time.Second)
	}
	if err == nil {
		err = nc.LastError()
	}
	if err != nil {
		nc.Close()
		return nil, err
	}
	return b, nil
}

func (r *registration) disable() {
	r.mu.Lock()
	r.active = false
	r.mu.Unlock()
}

// Register replaces the previous session of this room identity. An old
// unregister cannot remove its replacement, and unregister waits for an
// in-flight grant callback before returning. The callback must not unregister
// itself or replace its registration. Callbacks run without the Bus lock.
func (b *Bus) Register(meeting, user, sid string, grant func(issued, expires time.Time) bool) (unregister func()) {
	if !ValidID(meeting) || !ValidID(user) || !participantSID(sid) || grant == nil {
		return func() {}
	}
	key := grantKey{meeting, user}
	r := &registration{sid: sid, grant: grant, active: true}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return func() {}
	}
	old := b.grants[key]
	b.grants[key] = r
	b.mu.Unlock()
	if old != nil {
		old.disable()
	}
	return func() {
		b.mu.Lock()
		if b.grants[key] == r {
			delete(b.grants, key)
		}
		b.mu.Unlock()
		r.disable()
	}
}

func (b *Bus) Close() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	grants, rooms := b.grants, b.rooms
	b.grants, b.rooms = nil, nil
	b.mu.Unlock()
	for _, r := range grants {
		r.disable()
	}
	for _, l := range rooms {
		l.Close()
	}
	if b.nc != nil {
		b.nc.Close()
	}
	b.workers.Wait()
}

type nativeGrant struct {
	Version                  int
	Node, Meeting, User, SID string
	Issued, Expires          time.Time
}

// Exact keys, exactly one object, no duplicate keys or null values. A decoder
// into a struct alone also accepts case-insensitive keys and duplicate fields.
func busObject(data []byte, fields map[string]any) bool {
	d := json.NewDecoder(bytes.NewReader(data))
	if token, err := d.Token(); err != nil || token != json.Delim('{') {
		return false
	}
	for d.More() {
		token, err := d.Token()
		name, ok := token.(string)
		if err != nil || !ok || fields[name] == nil {
			return false
		}
		var raw json.RawMessage
		if d.Decode(&raw) != nil || bytes.Equal(raw, []byte("null")) || json.Unmarshal(raw, fields[name]) != nil {
			return false
		}
		delete(fields, name)
	}
	token, err := d.Token()
	return err == nil && token == json.Delim('}') && len(fields) == 0 && d.Decode(new(any)) == io.EOF
}

func parseGrant(data []byte, node string, now time.Time) (nativeGrant, bool) {
	var c nativeGrant
	var issued, expires string
	if len(data) > 4096 || !busObject(data, map[string]any{
		"version": &c.Version, "node_id": &c.Node, "meeting_id": &c.Meeting,
		"user_id": &c.User, "participant_sid": &c.SID, "issued_at": &issued, "expires_at": &expires,
	}) || c.Version != 1 || c.Node != node || !ValidID(c.Node) || !ValidID(c.Meeting) ||
		!ValidID(c.User) || !participantSID(c.SID) || len(issued) != 20 || len(expires) != 20 {
		return c, false
	}
	var err error
	c.Issued, err = time.Parse(time.RFC3339, issued)
	if err != nil || c.Issued.Format(time.RFC3339) != issued || !strings.HasSuffix(issued, "Z") {
		return c, false
	}
	c.Expires, err = time.Parse(time.RFC3339, expires)
	return c, err == nil && c.Expires.Format(time.RFC3339) == expires && strings.HasSuffix(expires, "Z") &&
		!c.Issued.After(now) && now.Before(c.Expires) && c.Expires.Sub(c.Issued) == grantLifetime
}

func (b *Bus) acceptGrant(data []byte, now time.Time) bool {
	c, ok := parseGrant(data, b.node, now)
	if !ok {
		return false
	}
	b.mu.Lock()
	r := b.grants[grantKey{c.Meeting, c.User}]
	b.mu.Unlock()
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.active || r.sid != c.SID || c.Issued.Before(r.issued) {
		return false
	}
	if r.granted && c.Issued.Equal(r.issued) {
		return true
	}
	if !r.grant(c.Issued, c.Expires) {
		return false
	}
	r.issued, r.granted = c.Issued, true
	return true
}

func (b *Bus) handleGrant(msg *nats.Msg) {
	if msg.Reply == "" || msg.Subject != "audio."+b.node+".grant" {
		return
	}
	response := []byte("denied")
	if b.acceptGrant(msg.Data, time.Now()) {
		response = []byte("ok")
	}
	_ = msg.Respond(response)
}

type levelSnapshot struct {
	At     time.Time          `json:"at"`
	Active map[string]float32 `json:"active"`
}

type levelReading struct {
	at    time.Time
	level float32
}

type remoteLevels struct {
	byBridge  map[string]levelSnapshot
	anyBridge map[string]levelReading
}

// Levels publishes only local measurements. Remote is a lock-free lookup and
// checks TTL itself, so a stopped publisher cannot leave a sticky cached level.
// A level is not RTP activity: callers must still require live source packets.
type Levels struct {
	bus           *Bus
	meeting       string
	closed        atomic.Bool
	done, stopped chan struct{}
	localMu       sync.Mutex
	local         map[string]levelReading
	remoteMu      sync.Mutex
	remote        atomic.Pointer[remoteLevels]
}

func (b *Bus) Levels(meeting string) *Levels {
	b.mu.Lock()
	if b.closed || !ValidID(meeting) {
		b.mu.Unlock()
		l := new(Levels)
		l.closed.Store(true)
		return l
	}
	l := &Levels{bus: b, meeting: meeting, done: make(chan struct{}), stopped: make(chan struct{}), local: make(map[string]levelReading)}
	old := b.rooms[meeting]
	b.rooms[meeting] = l
	b.workers.Add(1)
	go l.run()
	b.mu.Unlock()
	if old != nil {
		old.Close()
	}
	return l
}

func (l *Levels) Close() {
	if l.closed.CompareAndSwap(false, true) {
		close(l.done)
		l.bus.mu.Lock()
		if l.bus.rooms[l.meeting] == l {
			delete(l.bus.rooms, l.meeting)
		}
		l.bus.mu.Unlock()
		l.localMu.Lock()
		l.local = nil
		l.localMu.Unlock()
		l.remoteMu.Lock()
		l.remote.Store(nil)
		l.remoteMu.Unlock()
	}
	if l.stopped != nil {
		<-l.stopped
	}
}

func (l *Levels) Local(user string, level float32) {
	if l.closed.Load() || !ValidID(user) || !(level >= 0 && level <= 1) {
		return
	}
	l.localMu.Lock()
	defer l.localMu.Unlock()
	if l.closed.Load() {
		return
	}
	if level == 0 {
		delete(l.local, user)
	} else {
		l.local[user] = levelReading{time.Now().UTC(), level}
	}
}

func (l *Levels) Remote(user, bridge string) float32 {
	if l.closed.Load() {
		return 0
	}
	state := l.remote.Load()
	if state == nil {
		return 0
	}
	// On an Edge, its own Bridge also carries Origin and other Edges.
	if bridge == l.bus.node {
		r := state.anyBridge[user]
		if time.Since(r.at) < levelTTL {
			return r.level
		}
		return 0
	}
	snap := state.byBridge[bridge]
	if time.Since(snap.At) < levelTTL {
		return snap.Active[user]
	}
	return 0
}

func (l *Levels) snapshot(now time.Time) levelSnapshot {
	snap := levelSnapshot{At: now.UTC(), Active: make(map[string]float32)}
	l.localMu.Lock()
	defer l.localMu.Unlock()
	for user, r := range l.local {
		if now.Sub(r.at) >= levelTTL {
			delete(l.local, user)
			continue
		}
		snap.Active[user] = r.level
		// Republishing must not renew an old measurement's TTL.
		if r.at.Before(snap.At) {
			snap.At = r.at
		}
	}
	return snap
}

func (l *Levels) run() {
	defer l.bus.workers.Done()
	defer close(l.stopped)
	tick := time.NewTicker(levelInterval)
	defer tick.Stop()
	for {
		select {
		case <-l.done:
			return
		case <-tick.C:
			l.bus.mu.Lock()
			current := l.bus.rooms[l.meeting] == l
			l.bus.mu.Unlock()
			if !current || !l.bus.nc.IsConnected() {
				continue
			}
			snapshot := l.snapshot(time.Now())
			if len(snapshot.Active) == 0 {
				continue
			}
			data, err := json.Marshal(snapshot)
			if err == nil {
				_ = l.bus.nc.Publish("audio-levels."+l.bus.node+"."+l.meeting, data)
			}
		}
	}
}

func parseLevels(data []byte, now time.Time) (levelSnapshot, bool) {
	var snap levelSnapshot
	var at string
	var active json.RawMessage
	if len(data) > 64<<10 || !busObject(data, map[string]any{"at": &at, "active": &active}) || !strings.HasSuffix(at, "Z") {
		return snap, false
	}
	var err error
	snap.At, err = time.Parse(time.RFC3339Nano, at)
	if err != nil || snap.At.After(now.Add(100*time.Millisecond)) || now.Sub(snap.At) >= levelTTL {
		return snap, false
	}
	d := json.NewDecoder(bytes.NewReader(active))
	if token, err := d.Token(); err != nil || token != json.Delim('{') {
		return snap, false
	}
	snap.Active = make(map[string]float32)
	for d.More() {
		token, err := d.Token()
		user, ok := token.(string)
		if err != nil || !ok || !ValidID(user) {
			return snap, false
		}
		if _, exists := snap.Active[user]; exists {
			return snap, false
		}
		var level *float32
		if d.Decode(&level) != nil || level == nil || !(*level > 0 && *level <= 1) {
			return snap, false
		}
		snap.Active[user] = *level
	}
	token, err := d.Token()
	return snap, len(snap.Active) > 0 && err == nil && token == json.Delim('}') && d.Decode(new(any)) == io.EOF
}

func (b *Bus) handleLevels(msg *nats.Msg) {
	rest, ok := strings.CutPrefix(msg.Subject, "audio-levels.")
	if !ok {
		return
	}
	node, meeting, ok := strings.Cut(rest, ".")
	if !ok || !ValidID(node) || !ValidID(meeting) || node == b.node {
		return
	}
	b.mu.Lock()
	l := b.rooms[meeting]
	b.mu.Unlock()
	if l == nil || l.closed.Load() {
		return
	}
	now := time.Now()
	snap, ok := parseLevels(msg.Data, now)
	if ok {
		l.accept(node, snap, now)
	}
}

func (l *Levels) accept(node string, snap levelSnapshot, now time.Time) {
	l.remoteMu.Lock()
	defer l.remoteMu.Unlock()
	if l.closed.Load() {
		return
	}
	old := l.remote.Load()
	if old != nil && !snap.At.After(old.byBridge[node].At) {
		return
	}
	state := &remoteLevels{byBridge: make(map[string]levelSnapshot), anyBridge: make(map[string]levelReading)}
	if old != nil {
		for bridge, previous := range old.byBridge {
			if bridge != node && now.Sub(previous.At) < levelTTL {
				state.byBridge[bridge] = previous
			}
		}
	}
	state.byBridge[node] = snap
	for _, s := range state.byBridge {
		for user, level := range s.Active {
			if r, ok := state.anyBridge[user]; !ok || s.At.After(r.at) || s.At.Equal(r.at) && level > r.level {
				state.anyBridge[user] = levelReading{s.At, level}
			}
		}
	}
	l.remote.Store(state)
}
