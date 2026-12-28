package roomcontrol

import "sort"

// SessionState retains admission history until its actual room is destroyed.
// A departed session keeps its hand and decisions for an SDK reconnect, but is
// excluded from the visible roster. All access is serialized by the Room mutex.
type SessionState struct {
	Admission   Admission
	SID         string
	Permissions MediaPermissions
	Hand        bool
	Active      bool
	Denied      MediaPermissions
	retired     map[string]bool
}

func (s *SessionState) member() *Member {
	return &Member{
		Who:         &Ref{UserId: s.Admission.User, ParticipantSid: s.SID},
		DisplayName: s.Admission.DisplayName,
		IsHost:      s.Admission.Host,
		HandRaised:  s.Hand,
		Permissions: s.Permissions.wire(),
	}
}

// Authority exists only at the Origin and shares its Room's serializer.
type Authority struct {
	Meeting  string
	sessions map[string]*SessionState
	closed   bool
	ended    bool
}

func NewAuthority(meeting string) *Authority {
	return &Authority{Meeting: meeting, sessions: make(map[string]*SessionState)}
}

func (a *Authority) Close() {
	a.closed = true
	clear(a.sessions)
}

func (a *Authority) End() {
	if a.ended {
		return
	}
	a.ended = true
	for _, s := range a.sessions {
		s.Permissions = MediaPermissions{}
	}
}

func (a *Authority) admit(ad Admission, sid string) string {
	if a.closed || a.ended {
		return "meeting_ended"
	}
	old := a.sessions[ad.User]
	if old != nil {
		if ad.Generation < old.Admission.Generation {
			return "stale_session"
		}
		if ad.Generation == old.Admission.Generation {
			if ad.Join != old.Admission.Join || ad.Node != old.Admission.Node || ad.Origin != old.Admission.Origin || old.retired[sid] {
				return "stale_session"
			}
			if old.SID != sid {
				a.leave(ad.User, old.SID)
				old.SID = sid
			}
			return ""
		}
	}
	s := &SessionState{Admission: ad, SID: sid, Permissions: ad.Defaults}
	if old != nil {
		s.Denied = old.Denied
	}
	s.Permissions = s.Permissions.without(s.Denied)
	if ad.Host {
		s.Permissions = MediaPermissions{Microphone: true, Camera: true, Screen: true}
		s.Denied = MediaPermissions{}
	}
	a.sessions[ad.User] = s
	return ""
}

// leave fences this exact transport without discarding reconnect history.
func (a *Authority) leave(user, sid string) {
	s := a.sessions[user]
	if s == nil || s.SID != sid {
		return
	}
	s.Active = false
	if s.retired == nil {
		s.retired = make(map[string]bool)
	}
	s.retired[sid] = true
}

func (a *Authority) statesLocked() []*Member {
	out := make([]*Member, 0, len(a.sessions))
	for _, s := range a.sessions {
		if s.Active {
			out = append(out, s.member())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Who.UserId < out[j].Who.UserId })
	return out
}

func (a *Authority) command(node, user, sid string, r ControlRequest) (changed bool, code string) {
	if a.closed || a.ended {
		return false, "meeting_ended"
	}
	s := a.sessions[user]
	if s == nil || !s.Active || s.SID != sid || s.Admission.Node != node || s.retired[sid] {
		return false, "stale_session"
	}
	switch r.Action {
	case "sync":
		return false, ""
	case "set_hand":
		if r.Raised == nil {
			return false, "invalid_request"
		}
		changed = s.Hand != *r.Raised
		s.Hand = *r.Raised
		return changed, ""
	case "set_permission":
		if !s.Admission.Host || r.User == user {
			return false, "forbidden"
		}
		if r.Allowed == nil || (r.Source != "microphone" && r.Source != "camera" && r.Source != "screen") {
			return false, "invalid_request"
		}
		target := a.sessions[r.User]
		if target == nil || !target.Active || target.SID != r.SID || target.retired[r.SID] {
			return false, "stale_session"
		}
		changed = target.Permissions.set(r.Source, *r.Allowed)
		target.Denied.set(r.Source, !*r.Allowed)
		return changed, ""
	default:
		return false, "invalid_request"
	}
}
