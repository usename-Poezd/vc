package roomcontrol

import (
	"sort"
	"time"
)

// A departed logical session retains its decisions for bounded SDK recovery.
// Explicit bans are independent and last until this room is destroyed.
type sessionState struct {
	claims      Claims
	who         *Ref
	node        string
	link        *Link
	permissions MediaPermissions
	hand        bool
	active      bool
	departed    time.Time
}

func (s *sessionState) member() *Member {
	return &Member{Who: s.who, DisplayName: s.claims.DisplayName, IsHost: s.claims.Host, HandRaised: s.hand, Permissions: s.permissions.wire()}
}

type rootState struct {
	sessions map[string]*sessionState
	bans     map[string]MediaPermissions
}

const recoveryWindow = 2 * time.Minute

// Retain only the latest inactive decision per user, and expire it even when
// the room receives no further joins. Bans have the separate room lifetime.
func (r *Room) scheduleRecovery() {
	if r.recovery != nil || r.closed {
		return
	}
	delay, found := recoveryWindow, false
	now := time.Now()
	for _, s := range r.root.sessions {
		if !s.active {
			found = true
			delay = min(delay, s.departed.Add(recoveryWindow).Sub(now))
		}
	}
	if !found {
		return
	}
	r.recovery = time.AfterFunc(max(delay, 0), func() {
		r.mu.Lock()
		defer r.unlock()
		r.recovery = nil
		if r.closed {
			return
		}
		now := time.Now()
		for user, s := range r.root.sessions {
			if !s.active && !now.Before(s.departed.Add(recoveryWindow)) {
				delete(r.root.sessions, user)
			}
		}
		r.scheduleRecovery()
	})
}

func (r *Room) accept(node string, link *Link, v *Joined) string {
	if r.ended || r.closed {
		return "meeting_ended"
	}
	a := r.root
	now := time.Now()
	for user, s := range a.sessions {
		if !s.active && !now.Before(s.departed.Add(recoveryWindow)) {
			delete(a.sessions, user)
		}
	}
	old := a.sessions[v.Who.UserId]
	if old != nil && old.active {
		if sameRef(old.who, v.Who) && old.link == link && old.node == node {
			return ""
		}
		return "stale_session"
	}
	count := 0
	for _, s := range a.sessions {
		if s.active {
			count++
		}
	}
	if count >= maxMembers {
		return "forbidden"
	}
	c := Claims{User: v.Who.UserId, Session: v.Who.SessionId, Root: r.origin, DisplayName: v.DisplayName, Host: v.IsHost, Defaults: rights(v.Defaults)}
	defaults := c.Defaults
	if c.Host {
		defaults = MediaPermissions{Microphone: true, Camera: true, Screen: true}
	}
	s := &sessionState{claims: c, who: v.Who, node: node, link: link, permissions: defaults.without(a.bans[c.User]), active: true}
	if old != nil && old.who.SessionId == v.Who.SessionId {
		s.permissions, s.hand = old.permissions, old.hand
	}
	a.sessions[c.User] = s
	m := s.member()
	r.publish(&OriginMessage{Payload: &OriginMessage_Joined{Joined: m}})
	r.joined(m)
	return ""
}

func sameRef(a, b *Ref) bool {
	return a != nil && b != nil && a.UserId == b.UserId && a.SessionId == b.SessionId && a.ParticipantSid == b.ParticipantSid
}

func (a *rootState) statesLocked() []*Member {
	out := make([]*Member, 0, len(a.sessions))
	for _, s := range a.sessions {
		if s.active {
			out = append(out, s.member())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Who.UserId < out[j].Who.UserId })
	return out
}

func (r *Room) commandState(node string, who *Ref, q ControlRequest) (bool, string) {
	if r.ended || r.closed {
		return false, "meeting_ended"
	}
	s := r.current(node, who)
	if s == nil || !s.active {
		return false, "stale_session"
	}
	switch q.Action {
	case "set_hand":
		if q.Raised == nil {
			return false, "invalid_request"
		}
		changed := s.hand != *q.Raised
		s.hand = *q.Raised
		return changed, ""
	case "set_permission":
		if !s.claims.Host || q.User == who.UserId {
			return false, "forbidden"
		}
		if q.Allowed == nil || !validSource(q.Source) {
			return false, "invalid_request"
		}
		target := r.root.sessions[q.User]
		if target == nil || !target.active || target.who.ParticipantSid != q.SID {
			return false, "stale_session"
		}
		changed := target.permissions.set(q.Source, *q.Allowed)
		ban := r.root.bans[q.User]
		ban.set(q.Source, !*q.Allowed)
		if ban == (MediaPermissions{}) {
			delete(r.root.bans, q.User)
		} else {
			r.root.bans[q.User] = ban
		}
		return changed, ""
	default:
		return false, "invalid_request"
	}
}
