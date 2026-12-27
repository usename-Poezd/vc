package audio

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

func permissionSnapshot(now time.Time) PermissionSnapshot {
	return PermissionSnapshot{1, "edge-1", "meeting", "alice", "join", "PA_session", now, 1, MediaPermissions{Microphone: true}, now.Add(grantLifetime)}
}

func permissionSession(t *testing.T, apply func(MediaPermissions) bool) (*Bus, *PermissionSession) {
	t.Helper()
	b := testGrantBus()
	ctx, cancel := context.WithCancel(context.Background())
	s := &PermissionSession{bus: b, key: grantKey{"meeting", "alice"}, join: "join", sid: "PA_session", apply: apply, ctx: ctx, cancel: cancel}
	b.permissions = map[grantKey]*PermissionSession{s.key: s}
	t.Cleanup(b.Close)
	return b, s
}

func TestPermissionStrictSnapshot(t *testing.T) {
	now := time.Now().UTC()
	snapshot := permissionSnapshot(now)
	data := string(busJSON(t, snapshot))
	if _, ok := parsePermission([]byte(data), "edge-1", now); !ok {
		t.Fatal("valid snapshot rejected")
	}
	for _, invalid := range []string{
		strings.Replace(data, `"version":1`, `"version":1,"version":1`, 1),
		strings.Replace(data, `"camera":false`, `"camera":null`, 1),
		strings.Replace(data, `"camera":false,`, ``, 1),
		strings.Replace(data, `"screen":false`, `"screen":false,"audio":true`, 1),
		strings.Replace(data, `"join_id":"join"`, `"join_id":"join.*"`, 1),
		strings.Replace(data, `"participant_sid":"PA_session"`, `"participant_sid":"PA_bad_sid"`, 1),
		strings.Replace(data, `"revision":1`, `"revision":0`, 1),
		strings.Replace(data, `"node_id":"edge-1"`, `"node_id":"origin-1"`, 1),
		strings.Replace(data, `"version":1`, `"version":1,"extra":false`, 1),
		data + `{}`, strings.Repeat(" ", 4097),
	} {
		if _, ok := parsePermission([]byte(invalid), "edge-1", now); ok {
			t.Fatalf("invalid snapshot accepted: %s", invalid)
		}
	}
	for _, at := range []time.Time{now.Add(-time.Nanosecond), snapshot.Expires} {
		if _, ok := parsePermission([]byte(data), "edge-1", at); ok {
			t.Fatal("future or expired snapshot accepted")
		}
	}
	snapshot.Expires = snapshot.Expires.Add(time.Nanosecond)
	if _, ok := parsePermission(busJSON(t, snapshot), "edge-1", now); ok {
		t.Fatal("wrong lifetime accepted")
	}
}

func TestPermissionRevisionExpiryAndRecovery(t *testing.T) {
	now := time.Now().UTC()
	var applied []MediaPermissions
	b, s := permissionSession(t, func(p MediaPermissions) bool { applied = append(applied, p); return true })
	snap := permissionSnapshot(now)
	if !b.acceptPermission(busJSON(t, snap), now) {
		t.Fatal("initial grant rejected")
	}
	if !s.accept(snap, now) || len(applied) != 1 {
		t.Fatal("duplicate reapplied")
	}
	conflict := snap
	conflict.Permissions.Camera = true
	if s.accept(conflict, now) {
		t.Fatal("same revision conflict accepted")
	}
	for _, change := range []func(*PermissionSnapshot){
		func(p *PermissionSnapshot) { p.Join = "other" }, func(p *PermissionSnapshot) { p.SID = "PA_other" },
		func(p *PermissionSnapshot) { p.Meeting = "other" }, func(p *PermissionSnapshot) { p.User = "other" }, func(p *PermissionSnapshot) { p.Node = "other" },
	} {
		bad := snap
		change(&bad)
		if s.accept(bad, now) {
			t.Fatal("wrong session accepted")
		}
	}
	newer := snap
	newer.Revision = 2
	newer.Issued = now.Add(time.Second)
	newer.Expires = newer.Issued.Add(grantLifetime)
	newer.Permissions.Camera = true
	if !s.accept(newer, newer.Issued) {
		t.Fatal("new revision rejected")
	}
	if s.accept(snap, newer.Issued) {
		t.Fatal("old revision accepted")
	}
	s.expire(snap.Expires)
	if len(applied) != 2 {
		t.Fatal("obsolete expiry revoked fresh snapshot")
	}
	s.expire(newer.Expires)
	if applied[len(applied)-1] != (MediaPermissions{}) || s.revision != 2 {
		t.Fatal("expiry did not revoke while retaining revision")
	}
	newer.Issued = newer.Expires
	newer.Expires = newer.Issued.Add(grantLifetime)
	if !s.accept(newer, newer.Issued) || applied[len(applied)-1] != newer.Permissions {
		t.Fatal("same revision recovery failed")
	}
	s.Close()
	if s.accept(newer, newer.Issued) {
		t.Fatal("closed session accepted snapshot")
	}
}

func TestPermissionDeniedFencesDelayedSetUntilSync(t *testing.T) {
	for _, reason := range []string{"meeting-ended", "rejoined-on-other-node"} {
		t.Run(reason, func(t *testing.T) {
			now := time.Now().UTC()
			var applied []MediaPermissions
			b, s := permissionSession(t, func(p MediaPermissions) bool { applied = append(applied, p); return true })
			snapshot := permissionSnapshot(now)
			if !s.accept(snapshot, now) {
				t.Fatal("initial set rejected")
			}
			// The SQL state may have ended or moved to another node/join after
			// this command committed; denial invalidates even a recent set.
			s.denied()
			if s.confirmed || applied[len(applied)-1] != (MediaPermissions{}) {
				t.Fatal("denied did not revoke")
			}
			delayed := snapshot
			delayed.Issued = now.Add(time.Second)
			delayed.Expires = delayed.Issued.Add(grantLifetime)
			if b.acceptPermission(busJSON(t, delayed), delayed.Issued) {
				t.Fatal("delayed committed set restored invalid session")
			}
			delayed.Revision++
			delayed.Permissions.Camera = true
			if b.acceptPermission(busJSON(t, delayed), delayed.Issued) {
				t.Fatal("newer delayed revision bypassed denial")
			}
			replaced := delayed
			replaced.Node, replaced.Join, replaced.SID = "origin-1", "next", "PA_next"
			if s.acceptSync(replaced, delayed.Issued) || !s.fenced {
				t.Fatal("different session unfenced old transport")
			}
			snapshot.Issued, snapshot.Expires = delayed.Issued, delayed.Expires
			if !s.acceptSync(snapshot, snapshot.Issued) || s.fenced || applied[len(applied)-1] != snapshot.Permissions {
				t.Fatal("successful sync did not recover same revision")
			}
			if !b.acceptPermission(busJSON(t, delayed), delayed.Issued) {
				t.Fatal("revalidated transport rejected current set")
			}
		})
	}
}

func TestPermissionQueuedSnapshotCannotExtendExpiredLease(t *testing.T) {
	now := time.Now().UTC().Add(-grantLifetime - time.Second)
	_, s := permissionSession(t, func(MediaPermissions) bool { t.Fatal("expired queued snapshot applied"); return true })
	snapshot := permissionSnapshot(now)
	if s.accept(snapshot, now) {
		t.Fatal("pre-lock timestamp extended expired lease")
	}
}

func TestPermissionCloseWaitsForApplication(t *testing.T) {
	entered, release, closed := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	_, s := permissionSession(t, func(MediaPermissions) bool {
		once.Do(func() { close(entered); <-release })
		return true
	})
	now := time.Now().UTC()
	done := make(chan struct{})
	go func() { s.accept(permissionSnapshot(now), now); close(done) }()
	<-entered
	go func() { s.Close(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("close passed in-flight application")
	default:
	}
	close(release)
	awaitBus(t, done)
	awaitBus(t, closed)
}

func TestPermissionNATSSyncSetReplacementAndDenied(t *testing.T) {
	endpoint, _ := startGrantNATS(t, "-1")
	api := apiGrantNATS(t, endpoint)
	firstRequest := make(chan *nats.Msg, 8)
	_, err := api.Subscribe("permissions.edge-1.sync", func(msg *nats.Msg) { firstRequest <- msg })
	if err != nil {
		t.Fatal(err)
	}
	if err = api.Flush(); err != nil {
		t.Fatal(err)
	}
	b, err := Connect("edge-1", endpoint, "secret", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	var mu sync.Mutex
	var applied []MediaPermissions
	revokedSignal := make(chan struct{}, 8)
	callback := func(p MediaPermissions) bool {
		mu.Lock()
		applied = append(applied, p)
		mu.Unlock()
		if p == (MediaPermissions{}) {
			revokedSignal <- struct{}{}
		}
		return true
	}
	s := b.RegisterPermissions("meeting", "alice", "join", "PA_session", callback)
	defer s.Close()
	var request *nats.Msg
	select {
	case request = <-firstRequest:
	case <-time.After(2 * time.Second):
		t.Fatal("no immediate sync")
	}
	var fields map[string]any
	if json.Unmarshal(request.Data, &fields) != nil || fields["applied_revision"] != float64(0) || fields["join_id"] != "join" || !strings.HasPrefix(request.Reply, "_INBOX.permissions.edge-1.") {
		t.Fatal("incorrect sync request")
	}
	snapshot := permissionSnapshot(time.Now().UTC())
	response, err := api.Request("permissions.edge-1.set", busJSON(t, snapshot), time.Second)
	if err != nil || string(response.Data) != "ok" {
		t.Fatalf("set failed: %v %v", response, err)
	}
	// Denial is authoritative even when a committed set arrived while sync
	// was in flight. Subsequent delayed sets cannot restore this session.
	if err = request.Respond([]byte("denied")); err != nil {
		t.Fatal(err)
	}
	awaitBus(t, revokedSignal)
	response, err = api.Request("permissions.edge-1.set", busJSON(t, snapshot), time.Second)
	if err != nil || string(response.Data) != "denied" {
		t.Fatal("delayed set bypassed denied sync")
	}
	replacement := b.RegisterPermissions("meeting", "alice", "next", "PA_next", callback)
	defer replacement.Close()
	mu.Lock()
	revoked := applied[len(applied)-1] == (MediaPermissions{})
	mu.Unlock()
	if !revoked {
		t.Fatal("replacement left old transport publishing")
	}
	s.Close()
	b.mu.Lock()
	current := b.permissions[grantKey{"meeting", "alice"}]
	b.mu.Unlock()
	if current != replacement {
		t.Fatal("old close removed replacement")
	}
	response, err = api.Request("permissions.edge-1.set", busJSON(t, snapshot), time.Second)
	if err != nil || string(response.Data) != "denied" {
		t.Fatal("old transport accepted set")
	}
	var nextRequest *nats.Msg
	select {
	case nextRequest = <-firstRequest:
	case <-time.After(2 * time.Second):
		t.Fatal("replacement did not sync")
	}
	snapshot.Join = "next"
	snapshot.SID = "PA_next"
	snapshot.Issued = time.Now().UTC()
	snapshot.Expires = snapshot.Issued.Add(grantLifetime)
	if err = nextRequest.Respond(busJSON(t, snapshot)); err != nil {
		t.Fatal(err)
	}
}
