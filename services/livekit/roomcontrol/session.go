package roomcontrol

import (
	"context"
	"encoding/json"
	"sync"
	"time"
)

const queueDepth = 128

// mu orders registrations, the initial snapshot and every subsequent event.
// The only work performed for a transport under mu is a nonblocking enqueue.
type Room struct {
	node          string
	meeting       string
	mu            sync.Mutex
	origin        string
	closed, ended bool
	revocations   sync.WaitGroup
	recovery      *time.Timer
	locals        map[string]*LocalSession
	closing       map[string]*LocalSession

	// Root owns current and recoverable decisions; an Edge holds active state.
	root     *rootState
	links    map[string]*Link
	upstream *Link
	members  map[string]*Member

	failedLinks  []*Link
	failedLocals []*LocalSession
}

func NewRoom(node, meeting string) *Room {
	if !ValidID(node) || !ValidID(meeting) {
		return nil
	}
	return &Room{node: node, meeting: meeting, locals: make(map[string]*LocalSession), closing: make(map[string]*LocalSession)}
}
func (r *Room) Node() string { return r.node }

func (r *Room) bindOrigin(origin string) bool {
	if r.closed || r.ended {
		return false
	}
	if r.origin == "" {
		r.origin = origin
		if origin == r.Node() {
			r.root = &rootState{sessions: make(map[string]*sessionState), bans: make(map[string]MediaPermissions)}
			r.links = make(map[string]*Link)
		}
	}
	return origin == r.origin
}

// Drain failures only after everyone else has been offered the causal event.
// The resulting leave broadcasts can themselves find another failed writer.
func (r *Room) unlock() {
	for len(r.failedLinks)+len(r.failedLocals) > 0 {
		links, locals := r.failedLinks, r.failedLocals
		r.failedLinks, r.failedLocals = nil, nil
		for _, l := range links {
			l.close()
		}
		for _, s := range locals {
			s.close(true, true)
		}
	}
	r.mu.Unlock()
}

func (r *Room) Close() {
	r.mu.Lock()
	defer r.unlock()
	r.closed = true
	if r.recovery != nil {
		r.recovery.Stop()
		r.recovery = nil
	}
	for _, s := range r.locals {
		s.close(true, false)
	}
	if r.upstream != nil {
		r.upstream.close()
	}
	for _, l := range r.links {
		l.close()
	}
	if r.root != nil {
		clear(r.root.sessions)
		clear(r.root.bans)
	}
}

func (r *Room) End(ctx context.Context) error {
	r.mu.Lock()
	r.endLocked()
	// A concurrent exact close removes the transport from locals before its
	// worker actually revokes and disconnects it. End must include those local
	// shutdowns, but does not wait for their remote roster-cleanup echoes.
	shutdowns := make([]<-chan struct{}, 0, len(r.closing))
	for _, s := range r.closing {
		shutdowns = append(shutdowns, s.stopped)
	}
	r.unlock()
	for _, stopped := range shutdowns {
		select {
		case <-stopped:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	done := make(chan struct{})
	go func() { r.revocations.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Room) endLocked() {
	if r.ended || r.closed {
		return
	}
	r.ended = true
	if r.root != nil {
		for _, s := range r.root.sessions {
			s.permissions = MediaPermissions{}
		}
		r.publish(&OriginMessage{Payload: &OriginMessage_Ended{Ended: &RoomEnded{}}})
	}
	for _, s := range r.locals {
		if !s.active || s.jobs == nil {
			s.close(true, true)
			continue
		}
		r.revocations.Add(1)
		s.revoking = true
		s.enqueue(delivery{permissions: &MediaPermissions{}})
		s.syncLocked()
	}
}

type delivery struct {
	permissions *MediaPermissions
	event       ControlEvent
}

type LocalSession struct {
	room                                *Room
	who                                 *Ref
	claims                              Claims
	barrier, stopped                    chan struct{}
	leftSent, barrierDone               bool
	link                                *Link
	host                                bool
	active, writable, joined            bool
	syncRequested, synced, terminalSent bool
	closed, disconnect, revoking        bool
	jobs                                chan delivery
	done                                chan struct{}
}

func (r *Room) local(who *Ref) *LocalSession {
	s := r.locals[who.UserId]
	if s == nil || !sameRef(s.who, who) {
		return nil
	}
	return s
}

func (s *LocalSession) Live() bool {
	s.room.mu.Lock()
	defer s.room.mu.Unlock()
	return !s.closed && !s.room.ended
}

func (s *LocalSession) Attach(apply func(MediaPermissions) bool, send func(ControlEvent) error, disconnect func()) bool {
	r := s.room
	r.mu.Lock()
	defer r.mu.Unlock()
	if s.closed || r.ended || s.jobs != nil {
		return false
	}
	s.jobs = make(chan delivery, queueDepth)
	s.done = make(chan struct{})
	go s.run(apply, send, disconnect)
	return true
}

func (s *LocalSession) enqueue(d delivery) {
	select {
	case s.jobs <- d:
	default:
		s.room.failedLocals = append(s.room.failedLocals, s)
	}
}

// Only this worker touches the RTC transport. A revoke takes priority over
// queued grants. The lifecycle barrier waits for application, not browser I/O.
func (s *LocalSession) run(apply func(MediaPermissions) bool, send func(ControlEvent) error, disconnect func()) {
	r := s.room
	defer close(s.stopped)
	for {
		var d delivery
		select {
		case <-s.done:
		case d = <-s.jobs:
		}
		r.mu.Lock()
		closed, drop, ended, revoke := s.closed, s.disconnect, r.ended, s.revoking
		s.revoking = false
		r.mu.Unlock()
		if closed {
			if drop {
				apply(MediaPermissions{})
				disconnect()
			}
			if revoke {
				r.revocations.Done()
			}
			return
		}
		if revoke {
			if !apply(MediaPermissions{}) {
				s.fail(true)
				disconnect()
				r.revocations.Done()
				return
			}
			r.revocations.Done()
		}
		if ended && d.event.Event != "room_ended" {
			continue
		}
		if d.permissions != nil && !apply(*d.permissions) {
			s.fail(true)
			continue
		}
		if d.event.Event != "" && send(d.event) != nil {
			s.fail(false)
		}
	}
}

func (s *LocalSession) fail(applyFailed bool) {
	r := s.room
	r.mu.Lock()
	defer r.unlock()
	if s.closed {
		return
	}
	if applyFailed && r.upstream != nil {
		r.upstream.close()
	} else {
		s.close(true, true)
	}
}

func (s *LocalSession) Close() {
	s.room.mu.Lock()
	defer s.room.unlock()
	s.close(false, true)
}

func (s *LocalSession) close(disconnect, notify bool) {
	if s.closed {
		return
	}
	r := s.room
	s.closed, s.disconnect = true, disconnect
	if r.locals[s.who.UserId] == s {
		delete(r.locals, s.who.UserId)
	}
	r.closing[s.who.ParticipantSid] = s
	if s.done != nil {
		close(s.done)
	}
	if s.done == nil {
		close(s.stopped)
	}
	if !s.active || !s.leftSent {
		s.finishBarrier()
		return
	}
	if r.root != nil {
		if notify {
			r.leave(r.Node(), s.who)
		}
		s.finishBarrier()
	} else if notify && s.link != nil && s.link.current() {
		// Even after End, Left must follow any pending Joined in this FIFO.
		s.link.sendLeft(s.who)
	}
}

func (s *LocalSession) Writable() {
	s.room.mu.Lock()
	defer s.room.unlock()
	s.writable = true
	s.syncLocked()
}

func (s *LocalSession) Activate() {
	r := s.room
	r.mu.Lock()
	defer r.unlock()
	if s.closed || s.active {
		return
	}
	if r.ended || r.closed {
		s.close(true, true)
		return
	}
	s.active = true
	v := &Joined{Who: s.who, DisplayName: s.claims.DisplayName, IsHost: s.claims.Host, Defaults: s.claims.Defaults.wire()}
	s.leftSent = true
	if r.root != nil {
		if code := r.accept(r.Node(), nil, v); code != "" {
			s.close(true, false)
		}
	} else if s.link != nil && s.link.current() && s.link.ready {
		s.link.send(&EdgeMessage{Payload: &EdgeMessage_JoinedMember{JoinedMember: v}})
	} else {
		s.close(true, false)
	}
}

func (r *Room) current(node string, who *Ref) *sessionState {
	s := r.root.sessions[who.UserId]
	if s == nil || !sameRef(s.who, who) || s.node != node {
		return nil
	}
	if s.link != nil && !s.link.current() {
		return nil
	}
	return s
}

func (r *Room) leave(node string, who *Ref) {
	s := r.root.sessions[who.UserId]
	if s == nil || !sameRef(s.who, who) || s.node != node {
		return
	}
	active := s.active
	s.active = false
	s.departed = time.Now()
	r.scheduleRecovery()
	if active {
		if !r.ended {
			r.broadcastLeft(who)
		} else if s.link != nil && s.link.current() {
			// End suppresses roster deltas, not exact transport cleanup.
			s.link.send(&OriginMessage{Payload: &OriginMessage_Left{Left: who}})
		}
	}
}

func (r *Room) broadcastLeft(who *Ref) {
	r.publish(&OriginMessage{Payload: &OriginMessage_Left{Left: who}})
	r.fanout(ControlEvent{Event: "participant_left", User: who.UserId}, nil)
}

func (s *LocalSession) syncLocked() {
	if s.closed || !s.active || !s.writable {
		return
	}
	r := s.room
	if r.ended {
		if !s.terminalSent || s.syncRequested {
			s.enqueue(delivery{event: ControlEvent{Event: "room_ended"}})
		}
		s.terminalSent, s.syncRequested = true, false
		return
	}
	if !s.syncRequested || !s.joined {
		return
	}
	var members []*Member
	if r.root != nil {
		members = r.root.statesLocked()
	} else {
		members = make([]*Member, 0, len(r.members))
		for _, m := range r.members {
			members = append(members, m)
		}
	}
	for _, event := range snapshots(members, s.who.UserId) {
		s.enqueue(delivery{event: event})
	}
	s.syncRequested, s.synced = false, true
}

func (s *LocalSession) SubmitControl(data []byte) {
	q, err := parseControl(data)
	r := s.room
	r.mu.Lock()
	defer r.unlock()
	if s.closed {
		return
	}
	if err == nil && q.Action == "sync" {
		s.syncRequested = true
		s.syncLocked()
		return
	}
	if r.ended {
		s.syncLocked()
		return
	}
	if err != nil {
		s.reject("invalid_request")
		return
	}
	if !s.active || !s.joined {
		s.reject("stale_session")
		return
	}
	if r.root != nil {
		r.command(r.Node(), s.who, q)
		return
	}
	if q.Action == "set_hand" {
		r.upstream.send(&EdgeMessage{Payload: &EdgeMessage_SetHand{SetHand: &SetHand{Actor: s.who, Raised: *q.Raised}}})
	} else {
		target := r.members[q.User]
		if target == nil || target.Who.ParticipantSid != q.SID {
			s.reject("stale_session")
			return
		}
		r.upstream.send(&EdgeMessage{Payload: &EdgeMessage_SetPermission{SetPermission: &SetPermission{Actor: s.who, Target: target.Who, Source: q.Source, Allowed: *q.Allowed}}})
	}
}

func (s *LocalSession) reject(code string) {
	if s.writable && s.active {
		s.enqueue(delivery{event: ControlEvent{Event: "error", Error: code}})
	}
}

func (r *Room) command(node string, who *Ref, q ControlRequest) {
	changed, code := r.commandState(node, who, q)
	if code != "" {
		if node == r.Node() {
			if s := r.local(who); s != nil {
				s.reject(code)
			}
		} else {
			r.links[node].send(&OriginMessage{Payload: &OriginMessage_Rejected{Rejected: &Rejection{Actor: who, Error: code}}})
		}
		return
	}
	if !changed {
		return
	}
	if q.Action == "set_hand" {
		h := &SetHand{Actor: who, Raised: *q.Raised}
		r.publish(&OriginMessage{Payload: &OriginMessage_HandChanged{HandChanged: h}})
		r.handChanged(h)
	} else {
		m := r.root.sessions[q.User].member()
		change := &PermissionsChanged{Target: m.Who, Permissions: m.Permissions}
		r.publish(&OriginMessage{Payload: &OriginMessage_PermissionsChanged{PermissionsChanged: change}})
		r.permissionsChanged(m)
	}
}

// Events and their encoded bytes are immutable once enqueued. A joined event
// has at most two encodings: the host view and the redacted public view.
func (e ControlEvent) JSON() ([]byte, error) {
	if e.encoded != nil {
		return e.encoded, nil
	}
	return json.Marshal(e)
}

func (r *Room) fanout(public ControlEvent, private *ControlParticipant) {
	host := public
	host.Participant = private
	for _, s := range r.locals {
		if !s.synced {
			continue
		}
		e := &public
		if private != nil && s.host && private.User != s.who.UserId {
			e = &host
		} else if public.Event == "permissions_changed" {
			continue
		}
		if e.encoded == nil {
			e.encoded, _ = json.Marshal(e)
		}
		s.enqueue(delivery{event: *e})
	}
}

func (r *Room) joined(m *Member) {
	// The Edge projection can change while a browser still has this event queued.
	raised := m.HandRaised
	r.fanout(ControlEvent{Event: "participant_joined", User: m.Who.UserId, HandRaised: &raised, DisplayName: m.DisplayName}, participant(m))
	if s := r.local(m.Who); s != nil {
		s.joined = true
		allowed := rights(m.Permissions)
		s.enqueue(delivery{permissions: &allowed})
		s.syncLocked()
	}
}

func (r *Room) handChanged(h *SetHand) {
	r.fanout(ControlEvent{Event: "hand_changed", User: h.Actor.UserId, Raised: &h.Raised}, nil)
}

func (r *Room) permissionsChanged(m *Member) {
	if s := r.local(m.Who); s != nil {
		allowed := rights(m.Permissions)
		s.enqueue(delivery{permissions: &allowed})
	}
	r.fanout(ControlEvent{Event: "permissions_changed"}, participant(m))
}
