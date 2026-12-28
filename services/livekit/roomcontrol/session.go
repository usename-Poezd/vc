package roomcontrol

import (
	"encoding/json"
	"sync"
)

const queueDepth = 128

// mu orders registrations, the initial snapshot and every subsequent event.
// The only work performed for a transport under mu is a nonblocking enqueue.
type Room struct {
	bus           *Bus
	meeting       string
	mu            sync.Mutex
	origin        string
	closed, ended bool
	revocations   sync.WaitGroup
	locals        map[string]*LocalSession

	// Origin owns history; an Edge only materializes the active roster.
	authority *Authority
	links     map[string]*Link
	upstream  *Link
	members   map[string]*Member

	failedLinks  []*Link
	failedLocals []*LocalSession
}

func (r *Room) Node() string { return r.bus.node }

func (r *Room) bindOrigin(origin string) bool {
	if r.closed || r.ended {
		return false
	}
	if r.origin == "" {
		r.origin = origin
		if origin == r.Node() {
			r.authority = NewAuthority(r.meeting)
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

func (r *Room) close() {
	r.mu.Lock()
	defer r.unlock()
	r.closed = true
	for _, s := range r.locals {
		s.close(true, false)
	}
	if r.upstream != nil {
		r.upstream.close()
	}
	for _, l := range r.links {
		l.close()
	}
	if r.authority != nil {
		r.authority.Close()
	}
}

func (r *Room) end() *sync.WaitGroup {
	r.mu.Lock()
	defer r.unlock()
	r.endLocked()
	return &r.revocations
}

func (r *Room) endLocked() {
	if r.ended || r.closed {
		return
	}
	r.ended = true
	if r.authority != nil {
		r.authority.End()
		r.publish(&OriginMessage{Payload: &OriginMessage_Ended{Ended: &RoomEnded{}}})
	} else if r.upstream != nil {
		r.upstream.cancelReservations(errEnded)
	}
	for _, s := range r.locals {
		if s.jobs == nil {
			s.close(false, false)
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
	join                                string
	generation                          uint64
	host                                bool
	active, writable, joined            bool
	syncRequested, synced, terminalSent bool
	closed, disconnect, revoking        bool
	jobs                                chan delivery
	done                                chan struct{}
}

func (r *Room) register(ad Admission, who *Ref) *LocalSession {
	s := &LocalSession{room: r, who: who, join: ad.Join, generation: ad.Generation, host: ad.Host}
	r.locals[ad.User] = s
	return s
}

func (r *Room) local(who *Ref) *LocalSession {
	s := r.locals[who.UserId]
	if s == nil || s.who.ParticipantSid != who.ParticipantSid {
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
	delete(r.locals, s.who.UserId)
	if s.done != nil {
		close(s.done)
	}
	if !notify || r.ended {
		return
	}
	if r.authority != nil {
		r.leave(r.Node(), s.who)
	} else {
		r.upstream.sendLeft(s.who)
	}
}

func (r *Room) retire(who *Ref) {
	if s := r.local(who); s != nil {
		s.close(true, false)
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
	s.active = true
	if r.ended {
		s.syncLocked()
		return
	}
	if r.authority != nil {
		r.join(r.Node(), s.who)
	} else {
		r.upstream.send(&EdgeMessage{Payload: &EdgeMessage_Joined{Joined: s.who}})
	}
}

func (r *Room) current(node string, who *Ref) *SessionState {
	s := r.authority.sessions[who.UserId]
	if s == nil || s.SID != who.ParticipantSid || s.Admission.Node != node || s.retired[s.SID] {
		return nil
	}
	return s
}

func (r *Room) join(node string, who *Ref) {
	s := r.current(node, who)
	if s == nil || s.Active || r.ended {
		return
	}
	s.Active = true
	m := s.member()
	r.publish(&OriginMessage{Payload: &OriginMessage_Joined{Joined: m}})
	r.joined(m)
}

func (r *Room) leave(node string, who *Ref) {
	s := r.current(node, who)
	if s == nil {
		return
	}
	active := s.Active
	r.authority.leave(who.UserId, who.ParticipantSid)
	if active && !r.ended {
		r.broadcastLeft(who)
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
	if r.authority != nil {
		members = r.authority.statesLocked()
	} else {
		members = make([]*Member, 0, len(r.members))
		for _, m := range r.members {
			members = append(members, m)
		}
	}
	s.enqueue(delivery{event: snapshot(members, s.who.UserId)})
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
	if r.authority != nil {
		r.command(r.Node(), s.who, q)
		return
	}
	if q.Action == "set_hand" {
		r.upstream.send(&EdgeMessage{Payload: &EdgeMessage_SetHand{SetHand: &SetHand{Actor: s.who, Raised: *q.Raised}}})
	} else {
		target := &Ref{UserId: q.User, ParticipantSid: q.SID}
		r.upstream.send(&EdgeMessage{Payload: &EdgeMessage_SetPermission{SetPermission: &SetPermission{Actor: s.who, Target: target, Source: q.Source, Allowed: *q.Allowed}}})
	}
}

func (s *LocalSession) reject(code string) {
	if s.writable && s.active {
		s.enqueue(delivery{event: ControlEvent{Event: "error", Error: code}})
	}
}

func (r *Room) command(node string, who *Ref, q ControlRequest) {
	changed, code := r.authority.command(node, who.UserId, who.ParticipantSid, q)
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
		m := r.authority.sessions[q.User].member()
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
