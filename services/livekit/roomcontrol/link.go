package roomcontrol

import (
	"errors"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

const (
	maxFrame   = 16384
	batchSize  = 16
	maxMembers = 512
)

var errStream = errors.New("invalid room control stream")

// A Link is never resumed. Its writer and bootstrap belong to
// the particular pair of channels that delivered the Bridge handshake.
type Link struct {
	room                             *Room
	edge, command, instance, session string
	out                              chan []byte
	done                             chan struct{}
	ready, closed                    bool
	initial                          map[string]*Member
}

func canonicalUUID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id.String() == s
}

func (r *Room) AttachLink(origin, edge, command, instance string, write func([]byte) error, stop func()) (*Link, error) {
	if !ValidID(origin) || !ValidID(edge) || origin == edge || (r.Node() != origin && r.Node() != edge) || !canonicalUUID(command) || !canonicalUUID(instance) {
		return nil, errStream
	}
	r.mu.Lock()
	defer r.unlock()
	if !r.bindOrigin(origin) {
		return nil, errUnavailable
	}
	l := &Link{room: r, edge: edge, command: command, instance: instance, session: command + ":" + instance, out: make(chan []byte, queueDepth), done: make(chan struct{})}
	if r.root != nil {
		if old := r.links[edge]; old != nil {
			old.close()
		}
		r.links[edge] = l
		members := r.root.statesLocked()
		for {
			n := min(batchSize, len(members))
			snapshot := &RoomSnapshot{MeetingId: r.meeting, OriginId: origin, EdgeId: edge, CommandId: command, BridgeInstanceId: instance, Participants: members[:n], More: n < len(members)}
			l.send(&OriginMessage{Payload: &OriginMessage_Snapshot{Snapshot: snapshot}})
			if !snapshot.More {
				break
			}
			members = members[n:]
		}
	} else {
		if r.upstream != nil {
			r.upstream.close()
		}
		r.upstream = l
		l.initial = make(map[string]*Member)
	}
	// Close must interrupt a blocked write as well as a blocked reader.
	go func() { <-l.done; stop() }()
	go l.run(write)
	return l, nil
}

func (l *Link) run(write func([]byte) error) {
	for {
		select {
		case <-l.done:
			return
		case frame := <-l.out:
			select {
			case <-l.done:
				return
			default:
			}
			if write(frame) != nil {
				l.Close()
				return
			}
		}
	}
}

func (l *Link) Close() {
	l.room.mu.Lock()
	defer l.room.unlock()
	l.close()
}

func (l *Link) current() bool {
	r := l.room
	return !l.closed && (r.upstream == l || r.links[l.edge] == l)
}

func (l *Link) close() {
	if !l.current() {
		return
	}
	r := l.room
	l.closed, l.ready = true, false
	close(l.done)
	if r.upstream == l {
		r.upstream = nil
		r.members, l.initial = nil, nil
		for _, s := range r.locals {
			s.close(true, false)
		}
		return
	}
	delete(r.links, l.edge)
	if r.closed {
		return
	}
	for _, s := range r.root.sessions {
		if s.link == l && s.active {
			r.leave(l.edge, s.who)
		}
	}
}

func (l *Link) sendLeft(who *Ref) { l.send(&EdgeMessage{Payload: &EdgeMessage_Left{Left: who}}) }

func (l *Link) send(msg proto.Message) {
	frame, _ := proto.Marshal(msg)
	l.enqueue(frame)
}

func (r *Room) publish(msg *OriginMessage) {
	if len(r.links) == 0 {
		return
	}
	frame, _ := proto.Marshal(msg)
	for _, l := range r.links {
		l.enqueue(frame)
	}
}

func (l *Link) enqueue(frame []byte) {
	if len(frame) > 0 && len(frame) <= maxFrame {
		select {
		case l.out <- frame:
			return
		default:
		}
	}
	l.room.failedLinks = append(l.room.failedLinks, l)
}

// The protocol has no maps or packed numeric fields. Discarding unknowns and
// checking the re-encoded size also rejects merged oneofs and duplicate fields.
func decodeFrame(frame []byte, msg proto.Message) bool {
	if len(frame) == 0 || len(frame) > maxFrame {
		return false
	}
	opts := proto.UnmarshalOptions{DiscardUnknown: true, RecursionLimit: 12}
	return opts.Unmarshal(frame, msg) == nil && proto.Size(msg) == len(frame)
}

func (l *Link) Receive(frame []byte) error {
	r := l.room
	r.mu.Lock()
	defer r.unlock()
	if !l.current() {
		return errUnavailable
	}
	if r.upstream == l {
		var msg OriginMessage
		if decodeFrame(frame, &msg) && l.fromOrigin(&msg) {
			return nil
		}
	} else {
		var msg EdgeMessage
		if decodeFrame(frame, &msg) && l.fromEdge(&msg) {
			return nil
		}
	}
	l.close()
	return errStream
}

func validRef(who *Ref) bool {
	return who != nil && ValidID(who.UserId) && ValidID(who.SessionId) && participantSID(who.ParticipantSid)
}
func validMember(m *Member) bool {
	return m != nil && validRef(m.Who) && m.Permissions != nil && validDisplayName(m.DisplayName)
}
func validSource(source string) bool {
	return source == "microphone" || source == "camera" || source == "screen"
}

func (l *Link) fromEdge(msg *EdgeMessage) bool {
	r := l.room
	if !l.ready {
		if msg.GetReady() == nil {
			return false
		}
		l.ready = true
		return true
	}
	switch p := msg.Payload.(type) {
	case *EdgeMessage_JoinedMember:
		v := p.JoinedMember
		if v == nil || !validRef(v.Who) || v.Defaults == nil || !validDisplayName(v.DisplayName) {
			return false
		}
		if code := r.accept(l.edge, l, v); code != "" {
			l.send(&OriginMessage{Payload: &OriginMessage_Rejected{Rejected: &Rejection{Actor: v.Who, Error: code}}})
		}
	case *EdgeMessage_Left:
		if !validRef(p.Left) {
			return false
		}
		if s := r.current(l.edge, p.Left); s != nil && s.link == l && s.active {
			r.leave(l.edge, p.Left)
		} else {
			// A repeated exact Left is still an ordered cleanup barrier, but
			// never deletes a conflicting current transport.
			l.send(&OriginMessage{Payload: &OriginMessage_Left{Left: p.Left}})
		}
	case *EdgeMessage_SetHand:
		h := p.SetHand
		if !validRef(h.Actor) {
			return false
		}
		if !r.ended {
			r.command(l.edge, h.Actor, ControlRequest{Action: "set_hand", Raised: &h.Raised})
		}
	case *EdgeMessage_SetPermission:
		v := p.SetPermission
		if !validRef(v.Actor) || !validRef(v.Target) || !validSource(v.Source) {
			return false
		}
		if !r.ended {
			target := r.root.sessions[v.Target.UserId]
			if target == nil || !sameRef(target.who, v.Target) {
				l.send(&OriginMessage{Payload: &OriginMessage_Rejected{Rejected: &Rejection{Actor: v.Actor, Error: "stale_session"}}})
			} else {
				r.command(l.edge, v.Actor, ControlRequest{Action: "set_permission", User: v.Target.UserId, SID: v.Target.ParticipantSid, Source: v.Source, Allowed: &v.Allowed})
			}
		}
	default:
		return false
	}
	return true
}

func (l *Link) bootstrap(v *RoomSnapshot) bool {
	r := l.room
	if v == nil || v.MeetingId != r.meeting || v.OriginId != r.origin || v.EdgeId != l.edge || v.CommandId != l.command || v.BridgeInstanceId != l.instance ||
		len(v.Participants) > batchSize || v.More && len(v.Participants) != batchSize || len(l.initial)+len(v.Participants) > maxMembers {
		return false
	}
	for _, m := range v.Participants {
		if !validMember(m) || l.initial[m.Who.UserId] != nil {
			return false
		}
		l.initial[m.Who.UserId] = m
	}
	if !v.More {
		r.members, l.initial = l.initial, nil
		l.send(&EdgeMessage{Payload: &EdgeMessage_Ready{Ready: &Ready{}}})
		l.ready = true
		// Root replaces this Edge's old Link and removes its members before
		// emitting the new pair's snapshot. A complete snapshot excluding an
		// old exact Ref is therefore an authoritative cleanup barrier, even
		// when the old Link could not deliver its Left echo. Actual local RTC
		// shutdown remains a separate requirement of CloseTransport.
		for _, s := range r.closing {
			if s.link != nil && s.link != l && s.link.closed && r.member(s.who) == nil {
				s.finishBarrier()
			}
		}
	}
	return true
}

func (r *Room) member(who *Ref) *Member {
	if !validRef(who) {
		return nil
	}
	m := r.members[who.UserId]
	if m == nil || !sameRef(m.Who, who) {
		return nil
	}
	return m
}

func (l *Link) fromOrigin(msg *OriginMessage) bool {
	r := l.room
	if !l.ready {
		return l.bootstrap(msg.GetSnapshot())
	}
	switch p := msg.Payload.(type) {
	case *OriginMessage_Joined:
		m := p.Joined
		if !validMember(m) || r.members[m.Who.UserId] != nil || len(r.members) >= maxMembers {
			return false
		}
		r.members[m.Who.UserId] = m
		if !r.ended {
			r.joined(m)
		}
	case *OriginMessage_Left:
		if !validRef(p.Left) {
			return false
		}
		if s := r.closing[p.Left.ParticipantSid]; s != nil && sameRef(s.who, p.Left) && s.link == l {
			s.finishBarrier()
		}
		if r.member(p.Left) != nil {
			delete(r.members, p.Left.UserId)
			if !r.ended {
				r.fanout(ControlEvent{Event: "participant_left", User: p.Left.UserId}, nil)
			}
		}
	case *OriginMessage_HandChanged:
		h := p.HandChanged
		m := r.member(h.Actor)
		if m == nil {
			return false
		}
		m.HandRaised = h.Raised
		if !r.ended {
			r.handChanged(h)
		}
	case *OriginMessage_PermissionsChanged:
		v := p.PermissionsChanged
		m := r.member(v.Target)
		if m == nil || v.Permissions == nil {
			return false
		}
		m.Permissions = v.Permissions
		if !r.ended {
			r.permissionsChanged(m)
		}
	case *OriginMessage_Rejected:
		v := p.Rejected
		if !validRef(v.Actor) {
			return false
		}
		switch v.Error {
		case "forbidden", "invalid_request", "stale_session", "media_unavailable", "meeting_ended":
			if s := r.local(v.Actor); s != nil && !r.ended {
				s.reject(v.Error)
				if !s.joined {
					s.close(true, true)
				}
			}
		default:
			return false
		}
	case *OriginMessage_Ended:
		r.endLocked()
	default:
		return false
	}
	return true
}
