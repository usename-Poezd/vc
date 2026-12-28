package roomcontrol

import (
	"bytes"
	"context"
	"encoding/json"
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

type Admission struct {
	Version     int              `json:"version"`
	Meeting     string           `json:"meeting_id"`
	User        string           `json:"user_id"`
	Join        string           `json:"join_id"`
	Node        string           `json:"node_id"`
	Origin      string           `json:"origin_id"`
	Generation  uint64           `json:"generation"`
	Host        bool             `json:"is_host"`
	Defaults    MediaPermissions `json:"default_permissions"`
	DisplayName string           `json:"display_name,omitempty"`
}

var (
	errAdmissionDenied = errors.New("forbidden")
	errUnavailable     = errors.New("authority_unavailable")
	errStale           = errors.New("stale_session")
	errEnded           = errors.New("meeting_ended")
)

func (b *Bus) admission(ctx context.Context, meeting, user, join string) (Admission, error) {
	var a Admission
	if !b.nc.IsConnected() {
		return a, errUnavailable
	}
	data, _ := json.Marshal(struct {
		Version int    `json:"version"`
		Meeting string `json:"meeting_id"`
		User    string `json:"user_id"`
		Join    string `json:"join_id"`
		Node    string `json:"node_id"`
	}{1, meeting, user, join, b.node})
	reply, err := b.nc.RequestWithContext(ctx, "roomctl.api.admit."+b.node, data)
	if err != nil {
		return a, err
	}
	if bytes.Equal(reply.Data, []byte("denied")) {
		return a, errAdmissionDenied
	}
	if json.Unmarshal(reply.Data, &a) != nil || a.Version != 1 || a.Meeting != meeting || a.User != user || a.Join != join || a.Node != b.node || !ValidID(a.Origin) || a.Generation == 0 || !validDisplayName(a.DisplayName) {
		return a, errUnavailable
	}
	return a, nil
}

// A reservation belongs to one Link, never to the next connection to this Edge.
// A positive response installs the registration before reading another frame:
// an immediately following retirement must see it even if Admit hasn't woken up.
type reservation struct {
	ad      Admission
	done    chan struct{}
	session *LocalSession
	err     error
}

func (r *Room) checkAdmission(bridgeSession string) error {
	if r.closed {
		return errUnavailable
	}
	if r.ended {
		return errEnded
	}
	if r.origin == "" || r.authority != nil {
		if bridgeSession != "" {
			return errStale
		}
		return nil
	}
	if r.upstream == nil || !r.upstream.ready {
		return errUnavailable
	}
	if bridgeSession != r.upstream.session {
		return errStale
	}
	return nil
}

// RTC serializes duplicate handling through Join. Neither the API request nor
// the reservation round trip holds the room mutex.
func (r *Room) Admit(ctx context.Context, user, join, sid, bridgeSession string) (*LocalSession, error) {
	if !ValidID(user) || !ValidID(join) || !participantSID(sid) {
		return nil, errAdmissionDenied
	}
	r.mu.Lock()
	link := r.upstream
	err := r.checkAdmission(bridgeSession)
	r.mu.Unlock()
	if err != nil {
		return nil, err
	}
	ad, err := r.bus.admission(ctx, r.meeting, user, join)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.unlock()
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if link != r.upstream || !r.bindOrigin(ad.Origin) {
		return nil, errStale
	}
	if err = r.checkAdmission(bridgeSession); err != nil {
		return nil, err
	}
	if s := r.locals[user]; s != nil && s.who.ParticipantSid == sid {
		if s.join != join || s.generation != ad.Generation {
			return nil, errStale
		}
		return s, nil
	}
	who := &Ref{UserId: user, ParticipantSid: sid}
	if r.authority != nil {
		if code := r.reserve(ad, who); code != "" {
			return nil, errors.New(code)
		}
		return r.register(ad, who), nil
	}
	if link.pending[sid] != nil {
		return nil, errStale
	}
	p := &reservation{ad: ad, done: make(chan struct{})}
	link.pending[sid] = p
	link.send(&EdgeMessage{Payload: &EdgeMessage_Reserve{Reserve: &Reserve{Who: who, JoinId: join, Generation: ad.Generation, IsHost: ad.Host, Defaults: ad.Defaults.wire(), DisplayName: ad.DisplayName}}})
	r.unlock()
	select {
	case <-p.done:
	case <-ctx.Done():
	}
	r.mu.Lock()
	if err = ctx.Err(); err != nil {
		if link.pending[sid] == p {
			delete(link.pending, sid)
			link.sendLeft(who)
		} else if p.session != nil {
			p.session.close(false, true)
		}
		return nil, err
	}
	if p.err != nil {
		return nil, p.err
	}
	if r.ended || link != r.upstream || r.locals[user] != p.session {
		return nil, errStale
	}
	return p.session, nil
}

func (l *Link) resolve(who *Ref, code string) bool {
	p := l.pending[who.ParticipantSid]
	if p == nil {
		return true
	} // timed out: left is already queued
	if p.ad.User != who.UserId {
		return false
	}
	delete(l.pending, who.ParticipantSid)
	if code != "" {
		p.err = errors.New(code)
	} else {
		p.session = l.room.register(p.ad, who)
	}
	close(p.done)
	return true
}

func (l *Link) cancelReservations(err error) {
	for sid, p := range l.pending {
		delete(l.pending, sid)
		p.err = err
		close(p.done)
	}
}

// Origin only. Store the old coordinates before admit can change them in place.
func (r *Room) reserve(ad Admission, who *Ref) string {
	if r.ended {
		return "meeting_ended"
	}
	old := r.authority.sessions[ad.User]
	// Count reservations as well as ACTIVE participants. Inactive reconnect
	// history must not keep an otherwise empty room at capacity.
	if (old == nil || old.retired[old.SID]) && len(r.authority.sessions) >= maxMembers {
		reserved := 0
		for _, s := range r.authority.sessions {
			if !s.retired[s.SID] {
				reserved++
			}
		}
		if reserved >= maxMembers {
			return "forbidden"
		}
	}
	var previous *Ref
	var node string
	var active bool
	if old != nil && !old.retired[old.SID] {
		if old.SID == who.ParticipantSid {
			return "stale_session"
		}
		previous = &Ref{UserId: ad.User, ParticipantSid: old.SID}
		node, active = old.Admission.Node, old.Active
	}
	if code := r.authority.admit(ad, who.ParticipantSid); code != "" {
		return code
	}
	if previous != nil {
		if node == r.Node() {
			r.retire(previous)
		} else if l := r.links[node]; l != nil {
			l.send(&OriginMessage{Payload: &OriginMessage_Retired{Retired: previous}})
		}
		if active {
			r.broadcastLeft(previous)
		}
	}
	return ""
}
