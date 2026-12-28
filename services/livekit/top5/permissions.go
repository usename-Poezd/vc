package audio

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"sort"
	"sync"

	"github.com/nats-io/nuid"
)

// MediaPermissions permits voluntary publication, never device activation.
type MediaPermissions struct {
	Microphone bool `json:"microphone"`
	Camera     bool `json:"camera"`
	Screen     bool `json:"screen"`
}

type Admission struct {
	Version    int              `json:"version"`
	Meeting    string           `json:"meeting_id"`
	User       string           `json:"user_id"`
	Join       string           `json:"join_id"`
	Node       string           `json:"node_id"`
	Origin     string           `json:"origin_id"`
	Generation uint64           `json:"generation"`
	Host       bool             `json:"is_host"`
	Defaults   MediaPermissions `json:"default_permissions"`

	DisplayName string `json:"display_name,omitempty"`
}

type ControlRequest struct {
	Version int    `json:"version"`
	ID      string `json:"request_id"`
	Action  string `json:"action"`
	Raised  *bool  `json:"raised,omitempty"`
	User    string `json:"user_id,omitempty"`
	SID     string `json:"participant_sid,omitempty"`
	Source  string `json:"source,omitempty"`
	Allowed *bool  `json:"allowed,omitempty"`
}

type Hand struct {
	User string `json:"user_id"`
}
type ControlParticipant struct {
	User        string           `json:"user_id"`
	SID         string           `json:"participant_sid"`
	Permissions MediaPermissions `json:"permissions"`
	Pending     bool             `json:"pending"`
}
type Participation struct {
	Host bool `json:"is_host"`
	Self struct {
		User string `json:"user_id"`
		Hand bool   `json:"hand_raised"`
	} `json:"self"`
	Hands        []Hand                `json:"raised_hands"`
	Count        int                   `json:"count"`
	Roster       []string              `json:"roster"`
	DisplayNames map[string]string     `json:"display_names,omitempty"`
	Participants *[]ControlParticipant `json:"participants,omitempty"`
}
type ControlSnapshot struct {
	Version       int            `json:"version"`
	Epoch         string         `json:"epoch"`
	Revision      uint64         `json:"revision"`
	ID            string         `json:"request_id,omitempty"`
	Error         string         `json:"error,omitempty"`
	Participation *Participation `json:"participation,omitempty"`
}

type SessionState struct {
	Admission   Admission        `json:"admission"`
	SID         string           `json:"participant_sid"`
	Permissions MediaPermissions `json:"permissions"`
	Hand        bool             `json:"hand_raised"`
	Active      bool             `json:"active"`
	Applied     MediaPermissions `json:"applied_permissions"`
	Confirmed   bool             `json:"confirmed"`
	// Denials survive manual re-admission, but only within this actual room.
	Denied  MediaPermissions `json:"denied"`
	seen    map[string]ControlRequest
	order   []string
	retired map[string]bool
}

// Authority is owned by an actual RTC Room. It is never checkpointed.
type Authority struct {
	mu             sync.Mutex
	Meeting, Epoch string
	Revision       uint64
	sessions       map[string]*SessionState
	closed         bool
	ended          bool
}

func NewAuthority(meeting string) *Authority {
	return &Authority{Meeting: meeting, Epoch: nuid.Next(), Revision: 1, sessions: make(map[string]*SessionState)}
}
func (a *Authority) Close() { a.mu.Lock(); a.closed = true; clear(a.sessions); a.mu.Unlock() }
func (a *Authority) End() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.ended {
		return
	}
	a.ended = true
	for _, s := range a.sessions {
		s.Permissions = MediaPermissions{}
	}
	a.Revision++
}
func (a *Authority) admit(ad Admission, sid string) string {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed || a.ended {
		return "meeting_ended"
	}
	old := a.sessions[ad.User]
	if old != nil {
		if ad.Generation < old.Admission.Generation || ad.Generation == old.Admission.Generation && (ad.Join != old.Admission.Join || ad.Node != old.Admission.Node || old.retired[sid]) {
			return "stale_session"
		}
		if ad.Generation == old.Admission.Generation {
			if old.SID != sid {
				if old.retired == nil {
					old.retired = make(map[string]bool)
				}
				old.retired[old.SID] = true
				old.SID = sid
				old.Active = false
				old.Confirmed = false
				old.seen = make(map[string]ControlRequest)
				old.order = nil
				a.Revision++
			}
			return ""
		}
	}
	s := &SessionState{Admission: ad, SID: sid, Permissions: ad.Defaults, seen: make(map[string]ControlRequest)}
	if old != nil {
		s.Denied = old.Denied
	}
	s.Permissions.Microphone = s.Permissions.Microphone && !s.Denied.Microphone
	s.Permissions.Camera = s.Permissions.Camera && !s.Denied.Camera
	s.Permissions.Screen = s.Permissions.Screen && !s.Denied.Screen
	if ad.Host {
		s.Permissions = MediaPermissions{true, true, true}
		s.Denied = MediaPermissions{}
	}
	a.sessions[ad.User] = s
	a.Revision++
	return ""
}
func (a *Authority) states() []SessionState {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.statesLocked()
}
func (a *Authority) statesLocked() []SessionState {
	out := make([]SessionState, 0, len(a.sessions))
	for _, s := range a.sessions {
		c := *s
		c.seen = nil
		c.order = nil
		c.retired = nil
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Admission.User < out[j].Admission.User })
	return out
}
func (a *Authority) reconcile(node string, sessions []SessionState) {
	a.mu.Lock()
	defer a.mu.Unlock()
	active := make(map[string]SessionState, len(sessions))
	for _, s := range sessions {
		active[s.Admission.User] = s
	}
	for user, s := range a.sessions {
		if s.Admission.Node != node {
			continue
		}
		got, ok := active[user]
		if ok && (got.SID != s.SID || got.Admission.Join != s.Admission.Join || got.Admission.Generation != s.Admission.Generation) {
			continue
		}
		if !ok || !got.Active {
			if s.Active {
				s.Active = false
				s.Hand = false
				a.Revision++
			}
			continue
		}
		if !s.Active {
			s.Active = true
			a.Revision++
		}
		if got.Confirmed && (!s.Confirmed || s.Applied != got.Applied) {
			s.Applied = got.Applied
			s.Confirmed = true
			a.Revision++
		}
	}
}
func snapshot(epoch string, revision uint64, sessions []SessionState, user, sid, id, code string) ControlSnapshot {
	out := ControlSnapshot{Version: 1, Epoch: epoch, Revision: revision, ID: id, Error: code}
	var self *SessionState
	for i := range sessions {
		if sessions[i].Admission.User == user && sessions[i].SID == sid {
			self = &sessions[i]
			break
		}
	}
	if self == nil {
		if out.Error == "" {
			out.Error = "stale_session"
		}
		return out
	}
	p := &Participation{Host: self.Admission.Host, Hands: make([]Hand, 0), Roster: make([]string, 0)}
	p.Self.User = user
	p.Self.Hand = self.Hand
	if p.Host {
		items := make([]ControlParticipant, 0)
		p.Participants = &items
	}
	for _, s := range sessions {
		if !s.Active {
			continue
		}
		p.Roster = append(p.Roster, s.Admission.User)
		if s.Admission.DisplayName != "" {
			if p.DisplayNames == nil {
				p.DisplayNames = make(map[string]string)
			}
			p.DisplayNames[s.Admission.User] = s.Admission.DisplayName
		}
		if s.Hand {
			p.Hands = append(p.Hands, Hand{s.Admission.User})
		}
		if p.Host && s.Admission.User != user {
			*p.Participants = append(*p.Participants, ControlParticipant{s.Admission.User, s.SID, s.Permissions, !s.Confirmed || s.Applied != s.Permissions})
		}
	}
	p.Count = len(p.Roster)
	out.Participation = p
	return out
}
func parseControl(data []byte) (ControlRequest, error) {
	var r ControlRequest
	if len(data) > 4096 {
		return r, errors.New("invalid_request")
	}
	// Reject duplicates, case aliases, unknown fields and nulls before decoding.
	d := json.NewDecoder(bytes.NewReader(data))
	token, err := d.Token()
	if err != nil || token != json.Delim('{') {
		return r, errors.New("invalid_request")
	}
	fields := map[string]bool{"version": true, "request_id": true, "action": true, "raised": true, "user_id": true, "participant_sid": true, "source": true, "allowed": true}
	for d.More() {
		t, e := d.Token()
		k, ok := t.(string)
		if e != nil || !ok || !fields[k] {
			return r, errors.New("invalid_request")
		}
		delete(fields, k)
		var v json.RawMessage
		if d.Decode(&v) != nil || bytes.Equal(v, []byte("null")) {
			return r, errors.New("invalid_request")
		}
	}
	if t, e := d.Token(); e != nil || t != json.Delim('}') || d.Decode(new(any)) != io.EOF {
		return r, errors.New("invalid_request")
	}
	// Decode correlation independently: a malformed action field must still
	// receive a correlated rejection when its request_id is valid.
	var correlation struct {
		ID string `json:"request_id"`
	}
	if json.Unmarshal(data, &correlation) != nil || len(correlation.ID) == 0 || len(correlation.ID) > 128 {
		return r, errors.New("invalid_request")
	}
	if json.Unmarshal(data, &r) != nil || r.Version != 1 {
		r.ID = correlation.ID
		return r, errors.New("invalid_request")
	}
	switch r.Action {
	case "sync":
		if !fields["raised"] || !fields["allowed"] || !fields["user_id"] || !fields["participant_sid"] || !fields["source"] {
			return r, errors.New("invalid_request")
		}
	case "set_hand":
		if r.Raised == nil || !fields["allowed"] || !fields["user_id"] || !fields["participant_sid"] || !fields["source"] {
			return r, errors.New("invalid_request")
		}
	case "set_permission":
		if r.Raised != nil || r.Allowed == nil || !ValidID(r.User) || !participantSID(r.SID) || (r.Source != "microphone" && r.Source != "camera" && r.Source != "screen") {
			return r, errors.New("invalid_request")
		}
	default:
		return r, errors.New("invalid_request")
	}
	return r, nil
}
func (a *Authority) command(node, user, sid, epoch string, r ControlRequest) string {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed || a.ended {
		return "meeting_ended"
	}
	if epoch != a.Epoch {
		return "stale_revision"
	}
	s := a.sessions[user]
	if s == nil || !s.Active || s.SID != sid || s.Admission.Node != node {
		return "stale_session"
	}
	if previous, ok := s.seen[r.ID]; ok {
		a1, _ := json.Marshal(previous)
		a2, _ := json.Marshal(r)
		if !bytes.Equal(a1, a2) {
			return "invalid_request"
		}
		return ""
	}
	switch r.Action {
	case "sync":
	case "set_hand":
		if s.Hand != *r.Raised {
			s.Hand = *r.Raised
			a.Revision++
		}
	case "set_permission":
		if !s.Admission.Host || r.User == user {
			return "forbidden"
		}
		target := a.sessions[r.User]
		if target == nil || !target.Active || target.SID != r.SID {
			return "stale_session"
		}
		switch r.Source {
		case "microphone":
			target.Permissions.Microphone = *r.Allowed
			target.Denied.Microphone = !*r.Allowed
		case "camera":
			target.Permissions.Camera = *r.Allowed
			target.Denied.Camera = !*r.Allowed
		case "screen":
			target.Permissions.Screen = *r.Allowed
			target.Denied.Screen = !*r.Allowed
		}
		a.Revision++
	default:
		return "invalid_request"
	}
	if s.seen == nil {
		s.seen = make(map[string]ControlRequest)
	}
	if len(s.order) == 128 {
		delete(s.seen, s.order[0])
		s.order = s.order[1:]
	}
	s.seen[r.ID] = r
	s.order = append(s.order, r.ID)
	return ""
}
func (a *Authority) view() (string, uint64, []SessionState) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.Epoch, a.Revision, a.statesLocked()
}
