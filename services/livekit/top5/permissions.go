package audio

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
)

// MediaPermissions permits voluntary publication, never device activation.
type MediaPermissions struct {
	Microphone bool `json:"microphone"`
	Camera     bool `json:"camera"`
	Screen     bool `json:"screen"`
}

type PermissionSnapshot struct {
	Version     int              `json:"version"`
	Node        string           `json:"node_id"`
	Meeting     string           `json:"meeting_id"`
	User        string           `json:"user_id"`
	Join        string           `json:"join_id"`
	SID         string           `json:"participant_sid"`
	Issued      time.Time        `json:"issued_at"`
	Revision    int64            `json:"revision"`
	Permissions MediaPermissions `json:"permissions"`
	Expires     time.Time        `json:"expires_at"`
}

func permissionTime(value string) (time.Time, bool) {
	t, err := time.Parse(time.RFC3339Nano, value)
	return t, err == nil && strings.HasSuffix(value, "Z") && t.Format(time.RFC3339Nano) == value
}

func parsePermission(data []byte, node string, now time.Time) (PermissionSnapshot, bool) {
	var s PermissionSnapshot
	var issued, expires string
	var permissions json.RawMessage
	if len(data) > 4096 || !busObject(data, map[string]any{
		"version": &s.Version, "node_id": &s.Node, "meeting_id": &s.Meeting,
		"user_id": &s.User, "join_id": &s.Join, "participant_sid": &s.SID,
		"issued_at": &issued, "revision": &s.Revision, "permissions": &permissions, "expires_at": &expires,
	}) || s.Version != 1 || s.Node != node || !ValidID(s.Node) || !ValidID(s.Meeting) || !ValidID(s.User) || !ValidID(s.Join) || !participantSID(s.SID) || s.Revision <= 0 || !busObject(permissions, map[string]any{
		"microphone": &s.Permissions.Microphone, "camera": &s.Permissions.Camera, "screen": &s.Permissions.Screen,
	}) {
		return s, false
	}
	var ok bool
	if s.Issued, ok = permissionTime(issued); !ok {
		return s, false
	}
	if s.Expires, ok = permissionTime(expires); !ok {
		return s, false
	}
	return s, !s.Issued.After(now) && now.Before(s.Expires) && s.Expires.Sub(s.Issued) == grantLifetime
}

// PermissionSession serializes snapshots, revocation and expiry for one exact
// transport. Network requests never hold its mutex or the Bus mutex.
type PermissionSession struct {
	mu                sync.Mutex
	bus               *Bus
	key               grantKey
	join, sid         string
	apply             func(MediaPermissions) bool
	ctx               context.Context
	cancel            context.CancelFunc
	closed, confirmed bool
	revision          int64
	permissions       MediaPermissions
	issued, expires   time.Time
	fenced            bool
	expiry            *time.Timer
}

func (b *Bus) RegisterPermissions(meeting, user, join, sid string, apply func(MediaPermissions) bool) *PermissionSession {
	if !ValidID(meeting) || !ValidID(user) || !ValidID(join) || !participantSID(sid) || apply == nil {
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &PermissionSession{bus: b, key: grantKey{meeting, user}, join: join, sid: sid, apply: apply, ctx: ctx, cancel: cancel}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		cancel()
		return nil
	}
	if b.permissions == nil {
		b.permissions = make(map[grantKey]*PermissionSession)
	}
	old := b.permissions[s.key]
	b.permissions[s.key] = s
	b.workers.Add(1)
	b.mu.Unlock()
	if old != nil {
		old.Close()
	}
	go s.run()
	return s
}

func (s *PermissionSession) Close() {
	s.cancel()
	s.mu.Lock()
	if s.confirmed {
		s.revokeLocked()
	}
	s.closed = true
	if s.expiry != nil {
		s.expiry.Stop()
	}
	s.mu.Unlock()
	s.bus.mu.Lock()
	if s.bus.permissions[s.key] == s {
		delete(s.bus.permissions, s.key)
	}
	s.bus.mu.Unlock()
}

func (s *PermissionSession) revokeLocked() {
	if s.closed {
		return
	}
	s.apply(MediaPermissions{})
	s.confirmed = false
}

func (s *PermissionSession) expire(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.confirmed && !now.Before(s.expires) {
		s.revokeLocked()
	}
}

func (s *PermissionSession) accept(snapshot PermissionSnapshot, now time.Time) bool {
	return s.acceptSnapshot(snapshot, now, false)
}

func (s *PermissionSession) acceptSync(snapshot PermissionSnapshot, now time.Time) bool {
	return s.acceptSnapshot(snapshot, now, true)
}

func (s *PermissionSession) acceptSnapshot(snapshot PermissionSnapshot, now time.Time, revalidated bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	// A callback may have waited behind another application. Recheck the
	// actual deadline after acquiring the session lock, not just at parsing.
	if current := time.Now(); current.After(now) {
		now = current
	}
	if s.closed || s.fenced && !revalidated || snapshot.Node != s.bus.node || snapshot.Meeting != s.key.meeting || snapshot.User != s.key.user || snapshot.Join != s.join || snapshot.SID != s.sid || !now.Before(snapshot.Expires) || snapshot.Revision < s.revision || snapshot.Issued.Before(s.issued) || snapshot.Revision == s.revision && snapshot.Permissions != s.permissions {
		return false
	}
	if !s.confirmed || snapshot.Permissions != s.permissions {
		if !s.apply(snapshot.Permissions) {
			return false
		}
	}
	s.revision, s.permissions, s.issued = snapshot.Revision, snapshot.Permissions, snapshot.Issued
	s.confirmed = true
	if !time.Now().Before(snapshot.Expires) {
		s.revokeLocked()
		return false
	}
	if revalidated {
		s.fenced = false
	}
	if snapshot.Expires.After(s.expires) {
		s.expires = snapshot.Expires
		if s.expiry != nil {
			s.expiry.Stop()
		}
		s.expiry = time.AfterFunc(time.Until(snapshot.Expires), func() { s.expire(time.Now()) })
	} else if s.expiry == nil || !now.Before(s.expires) {
		s.expires = snapshot.Expires
		s.expiry = time.AfterFunc(time.Until(snapshot.Expires), func() { s.expire(time.Now()) })
	}
	return true
}

func (s *PermissionSession) denied() {
	s.mu.Lock()
	defer s.mu.Unlock()
	// A committed set may still be in flight after end or a different join.
	// Only a successful sync can establish that this transport is current again.
	s.fenced = true
	s.revokeLocked()
}

func (s *PermissionSession) sync() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	revision := s.revision
	if !s.confirmed {
		revision = 0
	}
	s.mu.Unlock()
	request := struct {
		Version int       `json:"version"`
		Node    string    `json:"node_id"`
		Meeting string    `json:"meeting_id"`
		User    string    `json:"user_id"`
		Join    string    `json:"join_id"`
		SID     string    `json:"participant_sid"`
		Issued  time.Time `json:"issued_at"`
		Applied int64     `json:"applied_revision"`
	}{1, s.bus.node, s.key.meeting, s.key.user, s.join, s.sid, time.Now().UTC(), revision}
	data, _ := json.Marshal(request)
	ctx, cancel := context.WithTimeout(s.ctx, time.Second)
	defer cancel()
	response, err := s.bus.nc.RequestWithContext(ctx, "permissions."+s.bus.node+".sync", data)
	if err != nil {
		return
	}
	if bytes.Equal(response.Data, []byte("denied")) {
		s.denied()
		return
	}
	if snapshot, ok := parsePermission(response.Data, s.bus.node, time.Now()); ok {
		s.acceptSync(snapshot, time.Now())
	}
}

func (s *PermissionSession) run() {
	defer s.bus.workers.Done()
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	s.sync()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			s.sync()
		}
	}
}

func (b *Bus) acceptPermission(data []byte, now time.Time) bool {
	snapshot, ok := parsePermission(data, b.node, now)
	if !ok {
		return false
	}
	b.mu.Lock()
	session := b.permissions[grantKey{snapshot.Meeting, snapshot.User}]
	b.mu.Unlock()
	return session != nil && session.accept(snapshot, now)
}

func (b *Bus) handlePermission(msg *nats.Msg) {
	if msg.Subject != "permissions."+b.node+".set" || msg.Reply == "" {
		return
	}
	response := []byte("denied")
	if b.acceptPermission(msg.Data, time.Now()) {
		response = []byte("ok")
	}
	_ = msg.Respond(response)
}
