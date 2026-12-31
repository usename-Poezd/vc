package roomcontrol

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"sort"
	"strings"
	"unicode/utf8"
)

type ControlRequest struct {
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

// ControlEvent contains one browser event. Room constructs its disjoint forms
// under its serializer; encoded is shared only by identical immutable events.
type ControlEvent struct {
	Event         string              `json:"event"`
	Participation *Participation      `json:"participation,omitempty"`
	More          bool                `json:"more,omitempty"`
	User          string              `json:"user_id,omitempty"`
	HandRaised    *bool               `json:"hand_raised,omitempty"`
	Raised        *bool               `json:"raised,omitempty"`
	DisplayName   string              `json:"display_name,omitempty"`
	Participant   *ControlParticipant `json:"participant,omitempty"`
	Error         string              `json:"error,omitempty"`
	encoded       []byte
}

func participant(m *Member) *ControlParticipant {
	return &ControlParticipant{User: m.Who.UserId, SID: m.Who.ParticipantSid, Permissions: rights(m.Permissions)}
}

func snapshot(members []*Member, user string) ControlEvent {
	var self *Member
	for _, m := range members {
		if m.Who.UserId == user {
			self = m
			break
		}
	}
	if self == nil {
		return ControlEvent{Event: "error", Error: "stale_session"}
	}
	p := &Participation{Host: self.IsHost, Hands: make([]Hand, 0), Roster: make([]string, 0, len(members))}
	p.Self.User, p.Self.Hand = user, self.HandRaised
	if p.Host {
		items := make([]ControlParticipant, 0, len(members)-1)
		p.Participants = &items
	}
	for _, m := range members {
		id := m.Who.UserId
		p.Roster = append(p.Roster, id)
		if m.DisplayName != "" {
			if p.DisplayNames == nil {
				p.DisplayNames = make(map[string]string)
			}
			p.DisplayNames[id] = m.DisplayName
		}
		if m.HandRaised {
			p.Hands = append(p.Hands, Hand{User: id})
		}
		if p.Host && id != user {
			*p.Participants = append(*p.Participants, *participant(m))
		}
	}
	sort.Strings(p.Roster)
	sort.Slice(p.Hands, func(i, j int) bool { return p.Hands[i].User < p.Hands[j].User })
	if p.Participants != nil {
		items := *p.Participants
		sort.Slice(items, func(i, j int) bool { return items[i].User < items[j].User })
	}
	p.Count = len(p.Roster)
	return ControlEvent{Event: "snapshot", Participation: p}
}

// Snapshot chunks are enqueued atomically with respect to subsequent deltas.
// Self and role are stable across chunks; Count describes this chunk so the
// browser can assemble a complete roster without exposing internal references.
func snapshots(members []*Member, user string) []ControlEvent {
	full := snapshot(members, user)
	if full.Participation == nil {
		return []ControlEvent{full}
	}
	p := full.Participation
	events := make([]ControlEvent, 0, (len(p.Roster)+31)/32)
	for start := 0; start < len(p.Roster); {
		end := min(start+32, len(p.Roster))
		for {
			part := *p
			part.Roster = p.Roster[start:end]
			part.Count = len(part.Roster)
			first, last := part.Roster[0], part.Roster[len(part.Roster)-1]
			lo := sort.Search(len(p.Hands), func(i int) bool { return p.Hands[i].User >= first })
			hi := sort.Search(len(p.Hands), func(i int) bool { return p.Hands[i].User > last })
			part.Hands = p.Hands[lo:hi]
			if p.Participants != nil {
				all := *p.Participants
				lo := sort.Search(len(all), func(i int) bool { return all[i].User >= first })
				hi := sort.Search(len(all), func(i int) bool { return all[i].User > last })
				items := all[lo:hi]
				part.Participants = &items
			}
			if len(p.DisplayNames) != 0 {
				part.DisplayNames = make(map[string]string, len(part.Roster))
				for _, id := range part.Roster {
					if name := p.DisplayNames[id]; name != "" {
						part.DisplayNames[id] = name
					}
				}
			}
			event := ControlEvent{Event: "snapshot", Participation: &part, More: end < len(p.Roster)}
			data, _ := json.Marshal(event)
			if len(data) <= 65536 {
				event.encoded = data
				events = append(events, event)
				start = end
				break
			}
			// The validated field limits guarantee that a single member fits.
			end = start + (end-start)/2
		}
	}
	return events
}

var errInvalidControl = errors.New("invalid_request")

func parseControl(data []byte) (ControlRequest, error) {
	var r ControlRequest
	invalid := errInvalidControl
	if len(data) > 4096 || !utf8.Valid(data) {
		return r, invalid
	}
	// Inspect every key before struct decoding: encoding/json otherwise accepts
	// duplicate keys, case-insensitive aliases and null boolean pointers.
	d := json.NewDecoder(bytes.NewReader(data))
	if token, err := d.Token(); err != nil || token != json.Delim('{') {
		return r, invalid
	}
	fields := map[string]bool{"action": true, "raised": true, "user_id": true, "participant_sid": true, "source": true, "allowed": true}
	for d.More() {
		token, err := d.Token()
		key, ok := token.(string)
		if err != nil || !ok || !fields[key] {
			return r, invalid
		}
		delete(fields, key)
		var value json.RawMessage
		if d.Decode(&value) != nil || bytes.Equal(value, []byte("null")) {
			return r, invalid
		}
	}
	if token, err := d.Token(); err != nil || token != json.Delim('}') || d.Decode(new(any)) != io.EOF {
		return r, invalid
	}
	if json.Unmarshal(data, &r) != nil {
		return ControlRequest{}, invalid
	}
	switch r.Action {
	case "sync":
		if !fields["raised"] || !fields["allowed"] || !fields["user_id"] || !fields["participant_sid"] || !fields["source"] {
			return ControlRequest{}, invalid
		}
	case "set_hand":
		if r.Raised == nil || !fields["allowed"] || !fields["user_id"] || !fields["participant_sid"] || !fields["source"] {
			return ControlRequest{}, invalid
		}
	case "set_permission":
		if !fields["raised"] || r.Allowed == nil || !ValidID(r.User) || !participantSID(r.SID) || (r.Source != "microphone" && r.Source != "camera" && r.Source != "screen") {
			return ControlRequest{}, invalid
		}
	default:
		return ControlRequest{}, invalid
	}
	return r, nil
}

// validDisplayName accepts omitted names, otherwise the API-normalized value.
func validDisplayName(name string) bool {
	if !utf8.ValidString(name) || utf8.RuneCountInString(name) > 64 || strings.TrimSpace(name) != name {
		return false
	}
	for _, r := range name {
		if r <= 0x1f || r >= 0x7f && r <= 0x9f || r == 0x061c || r == 0x200e || r == 0x200f || r >= 0x2028 && r <= 0x202e || r >= 0x2066 && r <= 0x2069 {
			return false
		}
	}
	return true
}
