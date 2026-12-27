package audio

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
)

const grantLifetime = 15 * time.Second

type grantKey struct{ meeting, user string }

type registration struct {
	mu      sync.Mutex
	sid     string
	grant   func(time.Time, time.Time) bool
	issued  time.Time
	active  bool
	granted bool
}

// Bus uses the Audio account for this node's grants and permission sessions,
// with one ACL-authorized response per request. Messages are not buffered
// through a reconnect.
type Bus struct {
	nc   *nats.Conn
	node string

	mu          sync.Mutex
	closed      bool
	grants      map[grantKey]*registration
	permissions map[grantKey]*PermissionSession
	workers     sync.WaitGroup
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
		nats.CustomInboxPrefix("_INBOX.permissions." + node),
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
	b := &Bus{nc: nc, node: node, grants: make(map[grantKey]*registration)}
	if _, err = nc.Subscribe("audio."+node+".grant", b.handleGrant); err == nil {
		_, err = nc.Subscribe("permissions."+node+".set", b.handlePermission)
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
	grants, permissions := b.grants, b.permissions
	b.grants, b.permissions = nil, nil
	b.mu.Unlock()
	for _, r := range grants {
		r.disable()
	}
	for _, s := range permissions {
		s.Close()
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
