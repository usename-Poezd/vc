package roomcontrol

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func authorityAdmission(user, node string, generation uint64, host bool, defaults MediaPermissions) Admission {
	return Admission{Version: 1, Meeting: "meeting", User: user, Join: "join-" + user, Node: node, Origin: "origin-1", Generation: generation, Host: host, Defaults: defaults}
}

func authorityJoin(t *testing.T, a *Authority, ad Admission, sid string) {
	t.Helper()
	if code := a.admit(ad, sid); code != "" {
		t.Fatalf("admit %s: %s", ad.User, code)
	}
	// The owning Room performs this transition only on the exact live SID.
	a.sessions[ad.User].Active = true
}

func authorityCommand(t *testing.T, a *Authority, node, user, sid string, request ControlRequest) {
	t.Helper()
	if _, code := a.command(node, user, sid, request); code != "" {
		t.Fatalf("%s by %s: %s", request.Action, user, code)
	}
}

func authoritySnapshot(a *Authority, user, sid string) ControlEvent {
	s := a.sessions[user]
	if s == nil || s.SID != sid {
		return ControlEvent{Event: "error", Error: "stale_session"}
	}
	return snapshot(a.statesLocked(), user)
}

func authorityParticipant(t *testing.T, a *Authority, user string) ControlParticipant {
	t.Helper()
	view := authoritySnapshot(a, "host", "PA_host")
	if view.Participation == nil || view.Participation.Participants == nil {
		t.Fatal("host did not receive participant permissions")
	}
	for _, item := range *view.Participation.Participants {
		if item.User == user {
			return item
		}
	}
	t.Fatalf("participant %s absent from host snapshot", user)
	return ControlParticipant{}
}

func TestSnapshotRosterActivityAndPrivacy(t *testing.T) {
	a := NewAuthority("meeting")
	for _, entry := range []struct {
		user, name         string
		host, active, hand bool
	}{
		{"unnamed", "", false, true, false},
		{"host", "Анна", true, true, true},
		{"absent", "Скрытое имя", false, false, true},
		{"guest", "Анна", false, true, true},
	} {
		ad := authorityAdmission(entry.user, "origin-1", 1, entry.host, MediaPermissions{Camera: true})
		ad.DisplayName = entry.name
		if code := a.admit(ad, "PA_"+entry.user); code != "" {
			t.Fatal(code)
		}
		a.sessions[entry.user].Active = entry.active
		a.sessions[entry.user].Hand = entry.hand
	}
	members := a.statesLocked()
	// Snapshot also sorts projections supplied in a different order by Edge.
	members[0], members[2] = members[2], members[0]
	guestEvent := snapshot(members, "guest")
	guest := guestEvent.Participation
	if guestEvent.Event != "snapshot" || guest == nil || !reflect.DeepEqual(guest.Roster, []string{"guest", "host", "unnamed"}) || guest.Count != 3 || !guest.Self.Hand || guest.Self.User != "guest" || guest.Host {
		t.Fatalf("guest snapshot: %+v", guestEvent)
	}
	if !reflect.DeepEqual(guest.Hands, []Hand{{User: "guest"}, {User: "host"}}) || !reflect.DeepEqual(guest.DisplayNames, map[string]string{"guest": "Анна", "host": "Анна"}) {
		t.Fatalf("guest hands/names: %+v", guest)
	}
	data, err := json.Marshal(guestEvent)
	if err != nil {
		t.Fatal(err)
	}
	for _, private := range []string{"participants", "participant_sid", "permissions", "PA_", "Скрытое имя", "pending", "version", "epoch", "revision", "request_id"} {
		if strings.Contains(string(data), private) {
			t.Fatalf("guest leaked %q: %s", private, data)
		}
	}
	host := snapshot(members, "host").Participation
	if !host.Host || host.Participants == nil || !reflect.DeepEqual(*host.Participants, []ControlParticipant{
		{User: "guest", SID: "PA_guest", Permissions: MediaPermissions{Camera: true}},
		{User: "unnamed", SID: "PA_unnamed", Permissions: MediaPermissions{Camera: true}},
	}) {
		t.Fatalf("host permissions: %+v", host)
	}
	// Constructed events must not refer back to mutable authority state.
	a.sessions["guest"].Admission.DisplayName = "Другое имя"
	a.sessions["guest"].Permissions = MediaPermissions{}
	a.sessions["guest"].Hand = false
	if host.DisplayNames["guest"] != "Анна" || (*host.Participants)[0].Permissions.Camera != true || guest.Self.Hand != true {
		t.Fatal("mutation changed a previously constructed snapshot")
	}
	a.leave("guest", "PA_guest")
	left := authoritySnapshot(a, "host", "PA_host").Participation
	if left.Count != 2 || !reflect.DeepEqual(left.Roster, []string{"host", "unnamed"}) || !reflect.DeepEqual(left.Hands, []Hand{{User: "host"}}) || len(left.DisplayNames) != 1 || len(*left.Participants) != 1 {
		t.Fatalf("departed member remains visible: %+v", left)
	}
	if got := snapshot(nil, "guest"); got.Event != "error" || got.Error != "stale_session" || got.Participation != nil {
		t.Fatalf("snapshot without authoritative self: %+v", got)
	}
}

func TestSnapshotHostAloneHasEmptyLists(t *testing.T) {
	a := NewAuthority("meeting")
	authorityJoin(t, a, authorityAdmission("host", "origin-1", 1, true, MediaPermissions{}), "PA_host")
	event := authoritySnapshot(a, "host", "PA_host")
	p := event.Participation
	if p.Hands == nil || p.Participants == nil || *p.Participants == nil || len(*p.Participants) != 0 || p.DisplayNames != nil {
		t.Fatalf("host-alone snapshot: %+v", p)
	}
	data, err := json.Marshal(event)
	if err != nil || !strings.Contains(string(data), `"raised_hands":[]`) || !strings.Contains(string(data), `"participants":[]`) || strings.Contains(string(data), "display_names") {
		t.Fatalf("empty lists JSON: %s, %v", data, err)
	}
}

func TestAuthorityHostAllSourcesAndGuestDefaults(t *testing.T) {
	a := NewAuthority("meeting")
	authorityJoin(t, a, authorityAdmission("host", "origin-1", 1, true, MediaPermissions{}), "PA_host")
	defaults := MediaPermissions{Microphone: true, Screen: true}
	ad := authorityAdmission("guest", "edge-1", 1, false, defaults)
	if code := a.admit(ad, "PA_guest"); code != "" {
		t.Fatal(code)
	}
	if got := a.statesLocked(); len(got) != 1 || got[0].Who.UserId != "host" {
		t.Fatalf("reserved participant became visible: %+v", got)
	}
	if a.sessions["host"].Permissions != (MediaPermissions{Microphone: true, Camera: true, Screen: true}) {
		t.Fatal("host lacks publication rights")
	}
	authorityJoin(t, a, ad, "PA_guest")
	if got := authorityParticipant(t, a, "guest"); got.Permissions != defaults {
		t.Fatalf("guest defaults: %+v", got)
	}
}

func TestAuthorityManualJoinPreservesFalseResetsTrueWhileResumePreserves(t *testing.T) {
	for _, source := range []string{"microphone", "camera", "screen"} {
		t.Run(source, func(t *testing.T) {
			a := NewAuthority("meeting")
			authorityJoin(t, a, authorityAdmission("host", "origin-1", 1, true, MediaPermissions{}), "PA_host")
			defaults := MediaPermissions{Microphone: true, Camera: true, Screen: true}
			guest := authorityAdmission("guest", "edge-1", 1, false, defaults)
			authorityJoin(t, a, guest, "PA_guest")
			permission := ControlRequest{Action: "set_permission", User: "guest", SID: "PA_guest", Source: source, Allowed: new(false)}
			authorityCommand(t, a, "origin-1", "host", "PA_host", permission)
			authorityCommand(t, a, "edge-1", "guest", "PA_guest", ControlRequest{Action: "set_hand", Raised: new(true)})
			expected := defaults
			expected.set(source, false)
			a.leave("guest", "PA_guest")
			authorityJoin(t, a, guest, "PA_resumed")
			if got := authorityParticipant(t, a, "guest").Permissions; got != expected || !a.sessions["guest"].Hand {
				t.Fatalf("SDK reconnect lost denial/hand: %+v", a.sessions["guest"])
			}
			guest.Generation++
			guest.Join = "manual-2"
			authorityJoin(t, a, guest, "PA_second")
			if got := authorityParticipant(t, a, "guest").Permissions; got != expected || a.sessions["guest"].Hand {
				t.Fatalf("manual admission lost denial or retained hand: %+v", a.sessions["guest"])
			}
			permission.SID, permission.Allowed = "PA_second", new(true)
			authorityCommand(t, a, "origin-1", "host", "PA_host", permission)
			a.leave("guest", "PA_second")
			authorityJoin(t, a, guest, "PA_resumedsecond")
			if got := authorityParticipant(t, a, "guest").Permissions; got != defaults {
				t.Fatalf("SDK reconnect reset explicit allow: %+v", got)
			}
			guest.Generation++
			guest.Join, guest.Defaults = "manual-3", MediaPermissions{}
			authorityJoin(t, a, guest, "PA_third")
			if got := authorityParticipant(t, a, "guest").Permissions; got != (MediaPermissions{}) {
				t.Fatalf("manual admission retained temporary allow: %+v", got)
			}
			guest.Generation++
			guest.Join, guest.Defaults = "manual-4", defaults
			authorityJoin(t, a, guest, "PA_fourth")
			if got := authorityParticipant(t, a, "guest").Permissions; got != defaults {
				t.Fatalf("allow did not remove persistent denial: %+v", got)
			}
		})
	}
}

func TestAuthorityIneffectiveDenialSurvivesManualJoin(t *testing.T) {
	for _, source := range []string{"microphone", "camera", "screen"} {
		t.Run(source, func(t *testing.T) {
			a := NewAuthority("meeting")
			authorityJoin(t, a, authorityAdmission("host", "origin-1", 1, true, MediaPermissions{}), "PA_host")
			guest := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{})
			authorityJoin(t, a, guest, "PA_guest")
			request := ControlRequest{Action: "set_permission", User: "guest", SID: "PA_guest", Source: source, Allowed: new(false)}
			if changed, code := a.command("origin-1", "host", "PA_host", request); changed || code != "" {
				t.Fatalf("ineffective denial emitted a change: %v %q", changed, code)
			}
			guest.Generation++
			guest.Join = "manual"
			guest.Defaults.set(source, true)
			authorityJoin(t, a, guest, "PA_next")
			if a.sessions["guest"].Permissions != (MediaPermissions{}) {
				t.Fatal("ineffective denial was not retained")
			}
		})
	}
}

func TestAuthorityHandsAuthorizationAndAssignments(t *testing.T) {
	a := NewAuthority("meeting")
	authorityJoin(t, a, authorityAdmission("host", "origin-1", 1, true, MediaPermissions{}), "PA_host")
	authorityJoin(t, a, authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{}), "PA_guest")
	for i, raised := range []bool{true, true, false} {
		changed, code := a.command("edge-1", "guest", "PA_guest", ControlRequest{Action: "set_hand", Raised: new(raised)})
		if changed != (i != 1) || code != "" || a.sessions["guest"].Hand != raised {
			t.Fatalf("hand assignment %d: changed=%v code=%q", i, changed, code)
		}
	}
	permission := ControlRequest{Action: "set_permission", User: "host", SID: "PA_host", Source: "screen", Allowed: new(false)}
	if changed, code := a.command("edge-1", "guest", "PA_guest", permission); changed || code != "forbidden" {
		t.Fatalf("guest altered another participant: %v %q", changed, code)
	}
	if changed, code := a.command("origin-1", "host", "PA_host", permission); changed || code != "forbidden" {
		t.Fatalf("host changed own permanent rights: %v %q", changed, code)
	}
	for _, actor := range []struct{ node, user, sid string }{
		{"origin-1", "guest", "PA_guest"},
		{"edge-1", "guest", "PA_old"},
		{"edge-1", "absent", "PA_guest"},
	} {
		if changed, code := a.command(actor.node, actor.user, actor.sid, ControlRequest{Action: "set_hand", Raised: new(true)}); changed || code != "stale_session" {
			t.Fatalf("spoofed actor accepted: %+v, %v %q", actor, changed, code)
		}
	}
	permission.User, permission.SID = "guest", "PA_guest"
	permission.Allowed = new(true)
	for i := range 2 {
		if changed, code := a.command("origin-1", "host", "PA_host", permission); changed != (i == 0) || code != "" {
			t.Fatalf("permission assignment %d: %v %q", i, changed, code)
		}
	}
	if got := authoritySnapshot(a, "host", "PA_host"); len(got.Participation.Hands) != 0 {
		t.Fatal("lowering hand retained a raised entry")
	}
}

func TestAuthorityGenerationAndTargetSIDFenceReplacedSessions(t *testing.T) {
	a := NewAuthority("meeting")
	authorityJoin(t, a, authorityAdmission("host", "origin-1", 1, true, MediaPermissions{}), "PA_host")
	old := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{})
	authorityJoin(t, a, old, "PA_old")
	next := old
	next.Generation, next.Join = 2, "new-join"
	authorityJoin(t, a, next, "PA_new")
	for _, stale := range []struct {
		ad  Admission
		sid string
	}{
		{old, "PA_old"},
		{func() Admission { ad := next; ad.Join = "other-join"; return ad }(), "PA_new"},
		{func() Admission { ad := next; ad.Node = "other-node"; return ad }(), "PA_new"},
		{func() Admission { ad := next; ad.Origin = "other-origin"; return ad }(), "PA_new"},
	} {
		if code := a.admit(stale.ad, stale.sid); code != "stale_session" {
			t.Fatalf("stale replacement accepted: %+v: %q", stale, code)
		}
	}
	allow := ControlRequest{Action: "set_permission", User: "guest", SID: "PA_new", Source: "camera", Allowed: new(true)}
	authorityCommand(t, a, "origin-1", "host", "PA_host", allow)
	authorityJoin(t, a, next, "PA_resumed")
	if code := a.admit(next, "PA_new"); code != "stale_session" {
		t.Fatalf("retired SDK transport replaced successor: %q", code)
	}
	a.leave("guest", "PA_new")
	if !a.sessions["guest"].Active || a.sessions["guest"].SID != "PA_resumed" {
		t.Fatal("late leave removed successor")
	}
	allow.SID, allow.Allowed = "PA_new", new(false)
	if changed, code := a.command("origin-1", "host", "PA_host", allow); changed || code != "stale_session" {
		t.Fatalf("old target modified successor: %v %q", changed, code)
	}
	if got := authorityParticipant(t, a, "guest"); got.SID != "PA_resumed" || got.Permissions != (MediaPermissions{Camera: true}) {
		t.Fatalf("successor changed: %+v", got)
	}
	a.leave("guest", "PA_resumed")
	state := a.sessions["guest"]
	if state.Active || state.SID != "PA_resumed" || !state.retired[state.SID] {
		t.Fatalf("leave did not fence exact SID: %+v", state)
	}
	if code := a.admit(next, "PA_resumed"); code != "stale_session" {
		t.Fatalf("departed transport resurrected: %q", code)
	}
}

func TestAuthorityReservedActorsAndTargetsCannotCommand(t *testing.T) {
	a := NewAuthority("meeting")
	authorityJoin(t, a, authorityAdmission("host", "origin-1", 1, true, MediaPermissions{}), "PA_host")
	if code := a.admit(authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{}), "PA_guest"); code != "" {
		t.Fatal(code)
	}
	if _, code := a.command("edge-1", "guest", "PA_guest", ControlRequest{Action: "set_hand", Raised: new(true)}); code != "stale_session" {
		t.Fatalf("reservation commanded before ACTIVE: %q", code)
	}
	if _, code := a.command("origin-1", "host", "PA_host", ControlRequest{Action: "set_permission", User: "guest", SID: "PA_guest", Source: "camera", Allowed: new(true)}); code != "stale_session" {
		t.Fatalf("reserved target obtained publication: %q", code)
	}
	a.leave("guest", "PA_guest")
	if code := a.admit(authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{}), "PA_guest"); code != "stale_session" {
		t.Fatalf("cancelled reservation resurrected: %q", code)
	}
}

func TestAuthorityRoomResetClearsOverridesAndEndRemainsTerminal(t *testing.T) {
	a := NewAuthority("meeting")
	host := authorityAdmission("host", "origin-1", 1, true, MediaPermissions{})
	guest := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{Microphone: true})
	authorityJoin(t, a, host, "PA_host")
	authorityJoin(t, a, guest, "PA_guest")
	deny := ControlRequest{Action: "set_permission", User: "guest", SID: "PA_guest", Source: "microphone", Allowed: new(false)}
	authorityCommand(t, a, "origin-1", "host", "PA_host", deny)
	a.Close()
	fresh := NewAuthority("meeting")
	authorityJoin(t, fresh, host, "PA_host")
	authorityJoin(t, fresh, guest, "PA_guest")
	if authorityParticipant(t, fresh, "guest").Permissions != guest.Defaults {
		t.Fatal("recreated room retained an old denial")
	}
	if code := fresh.admit(authorityAdmission("reserved", "edge-1", 1, false, MediaPermissions{Camera: true}), "PA_reserved"); code != "" {
		t.Fatal(code)
	}
	for range 2 {
		fresh.End()
		for user, state := range fresh.sessions {
			if state.Permissions != (MediaPermissions{}) {
				t.Fatalf("ended room retained %s publication: %+v", user, state.Permissions)
			}
		}
		if got := authoritySnapshot(fresh, "guest", "PA_guest"); got.Participation == nil || got.Participation.Count != 2 {
			t.Fatal("ending removed listening participants")
		}
		if changed, code := fresh.command("origin-1", "host", "PA_host", deny); changed || code != "meeting_ended" {
			t.Fatalf("ended room accepted control: %v %q", changed, code)
		}
		guest.Generation++
		if code := fresh.admit(guest, "PA_new"); code != "meeting_ended" {
			t.Fatalf("ended room accepted admission: %q", code)
		}
	}
	if code := a.admit(host, "PA_closed"); code != "meeting_ended" {
		t.Fatalf("closed authority accepted admission: %q", code)
	}
}

func TestControlRequestStrictValidation(t *testing.T) {
	for _, data := range []string{
		`{"action":"sync"}`,
		`{"action":"set_hand","raised":false}`,
		`{"action":"set_hand","raised":true}`,
		`{"action":"set_permission","user_id":"guest","participant_sid":"PA_guest","source":"screen","allowed":false}`,
		`{"action":"set_permission","user_id":"guest","participant_sid":"PA_guest","source":"camera","allowed":true}`,
		`{"action":"set_permission","user_id":"guest","participant_sid":"PA_guest","source":"microphone","allowed":false}`,
	} {
		if _, err := parseControl([]byte(data)); err != nil {
			t.Fatalf("valid control rejected: %s: %v", data, err)
		}
	}
	for _, data := range []string{
		``, `null`, `[]`, `{}`, `true`, `"sync"`,
		`{"action":"sync","action":"sync"}`,
		`{"Action":"sync"}`,
		`{"action":"sync","extra":false}`,
		`{"action":null}`, `{"action":7}`, `{"action":{}}`,
		`{"action":"sync","raised":false}`,
		`{"action":"sync","user_id":""}`,
		`{"action":"sync","participant_sid":""}`,
		`{"action":"sync","source":""}`,
		`{"action":"sync","allowed":false}`,
		`{"action":"sync","version":1}`,
		`{"action":"sync","epoch":"old"}`,
		`{"action":"sync","revision":1}`,
		`{"action":"sync","request_id":"old"}`,
		`{"action":"set_hand"}`,
		`{"action":"set_hand","raised":null}`,
		`{"action":"set_hand","raised":"true"}`,
		`{"action":"set_hand","raised":1}`,
		`{"action":"set_hand","raised":true,"raised":false}`,
		`{"action":"set_hand","raised":true,"user_id":"host"}`,
		`{"action":"set_hand","raised":true,"allowed":false}`,
		`{"action":"set_permission","user_id":"guest","participant_sid":"PA_guest","source":"audio","allowed":true}`,
		`{"action":"set_permission","user_id":"guest","participant_sid":"TR_guest","source":"camera","allowed":true}`,
		`{"action":"set_permission","user_id":"guest","participant_sid":"PA_bad_sid","source":"camera","allowed":true}`,
		`{"action":"set_permission","user_id":"bad.id","participant_sid":"PA_guest","source":"camera","allowed":true}`,
		`{"action":"set_permission","user_id":"guest","participant_sid":"PA_guest","source":"camera"}`,
		`{"action":"set_permission","user_id":"guest","participant_sid":"PA_guest","source":"camera","allowed":null}`,
		`{"action":"set_permission","user_id":"guest","participant_sid":"PA_guest","source":"camera","allowed":"false"}`,
		`{"action":"set_permission","user_id":"guest","participant_sid":"PA_guest","source":"camera","allowed":0}`,
		`{"action":"set_permission","user_id":"guest","participant_sid":"PA_guest","source":"camera","allowed":true,"raised":false}`,
		`{"action":"sync"}{}`, `{"action":"sync"} true`,
		"{\"action\":\"sy" + string([]byte{0xff}) + "nc\"}",
		`{"action":"set_permission","user_id":"\ud800","participant_sid":"PA_guest","source":"camera","allowed":true}`,
		strings.Repeat(" ", 4097),
	} {
		if _, err := parseControl([]byte(data)); err == nil || err.Error() != "invalid_request" {
			t.Fatalf("invalid control accepted: %s: %v", data, err)
		}
	}
	base := `{"action":"sync"}`
	atLimit := base + strings.Repeat(" ", 4096-len(base))
	if _, err := parseControl([]byte(atLimit)); err != nil {
		t.Fatalf("4096-byte request rejected: %v", err)
	}
	if _, err := parseControl([]byte(atLimit + " ")); err == nil {
		t.Fatal("4097-byte request accepted")
	}
}

func TestControlDisplayNameValidation(t *testing.T) {
	for _, name := range []string{"", "Анна", "Анна Мария", "a  b", strings.Repeat("я", 64), strings.Repeat("😀", 64)} {
		if !validDisplayName(name) {
			t.Fatalf("valid name rejected: %q", name)
		}
	}
	for _, name := range []string{" ", " Анна", "Анна ", "\u00a0Анна", "Анна\u3000", strings.Repeat("я", 65), string([]byte{0xff})} {
		if validDisplayName(name) {
			t.Fatalf("invalid name accepted: %q", name)
		}
	}
	for r := rune(0); r <= 0x9f; r++ {
		if r > 0x1f && r < 0x7f {
			continue
		}
		if validDisplayName("a" + string(r) + "b") {
			t.Fatalf("control U+%04X accepted", r)
		}
	}
	for _, r := range []rune{0x061c, 0x200e, 0x200f, 0x2028, 0x2029, 0x202a, 0x202b, 0x202c, 0x202d, 0x202e, 0x2066, 0x2067, 0x2068, 0x2069} {
		if validDisplayName("a" + string(r) + "b") {
			t.Fatalf("bidi/separator U+%04X accepted", r)
		}
	}
}

func TestMediaPermissionsWireRoundTrip(t *testing.T) {
	for bits := range 8 {
		p := MediaPermissions{Microphone: bits&1 != 0, Camera: bits&2 != 0, Screen: bits&4 != 0}
		if got := rights(p.wire()); got != p {
			t.Fatalf("rights round trip: %+v became %+v", p, got)
		}
	}
	if got := rights(nil); got != (MediaPermissions{}) {
		t.Fatalf("missing rights granted permissions: %+v", got)
	}
}
