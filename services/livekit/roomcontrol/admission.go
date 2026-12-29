package roomcontrol

import (
	"context"
	"errors"
	"strings"
)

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

type Claims struct {
	User, Session, Root, DisplayName string
	Host                             bool
	Defaults                         MediaPermissions
}

var (
	errAdmissionDenied = errors.New("forbidden")
	errUnavailable     = errors.New("media_unavailable")
	errStale           = errors.New("stale_session")
	errEnded           = errors.New("meeting_ended")
)

// Register checks only signed local coordinates. Presence begins at ACTIVE.
func (r *Room) Register(ctx context.Context, c Claims, sid, bridgeSession string) (*LocalSession, error) {
	if !ValidID(c.User) || !ValidID(c.Session) || !ValidID(c.Root) || !participantSID(sid) || !validDisplayName(c.DisplayName) {
		return nil, errAdmissionDenied
	}
	r.mu.Lock()
	defer r.unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.closed {
		return nil, errUnavailable
	}
	if r.ended {
		return nil, errEnded
	}
	if !r.bindOrigin(c.Root) {
		return nil, errStale
	}
	if r.root != nil {
		if bridgeSession != "" {
			return nil, errStale
		}
	} else if r.upstream == nil || !r.upstream.ready {
		return nil, errUnavailable
	} else if bridgeSession != r.upstream.session {
		return nil, errStale
	}
	if s := r.locals[c.User]; s != nil {
		if s.who.SessionId == c.Session && s.who.ParticipantSid == sid {
			return s, nil
		}
		return nil, errStale
	}
	if len(r.locals) >= maxMembers {
		return nil, errAdmissionDenied
	}
	s := &LocalSession{room: r, who: &Ref{UserId: c.User, SessionId: c.Session, ParticipantSid: sid}, claims: c, host: c.Host, barrier: make(chan struct{}), stopped: make(chan struct{})}
	s.link = r.upstream
	r.locals[c.User] = s
	return s, nil
}
