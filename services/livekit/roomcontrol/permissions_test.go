package roomcontrol

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

func hostParticipant(t *testing.T, host *controlObserver, user string) ControlParticipant {
	t.Helper()
	p := host.sync(t)
	if p.Participants == nil {
		t.Fatal("host snapshot omitted administrative rights")
	}
	for _, item := range *p.Participants {
		if item.User == user {
			return item
		}
	}
	t.Fatalf("participant %s absent", user)
	return ControlParticipant{}
}

func closeControl(t *testing.T, room *Room, s *LocalSession) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := room.CloseTransport(ctx, s.who.UserId, s.who.SessionId, s.who.ParticipantSid); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotRosterActivityAndPrivacy(t *testing.T) {
	r := controlRoom(t, "origin-1")
	observers := map[string]*controlObserver{}
	for _, entry := range []struct {
		user, name         string
		host, active, hand bool
	}{
		{"unnamed", "", false, true, false}, {"host", "Анна", true, true, true}, {"absent", "Скрытое имя", false, false, true}, {"guest", "Анна", false, true, true},
	} {
		c := testClaims(entry.user, entry.host, MediaPermissions{Camera: true})
		c.DisplayName = entry.name
		o := observeControl(t, registerControl(t, r, c, "PA_"+entry.user, ""))
		observers[entry.user] = o
		if entry.active {
			o.activate(t)
			if entry.hand {
				submitControl(t, o.session, ControlRequest{Action: "set_hand", Raised: new(true)})
			}
		}
	}
	guest := observers["guest"].sync(t)
	if !reflect.DeepEqual(guest.Roster, []string{"guest", "host", "unnamed"}) || guest.Count != 3 || !guest.Self.Hand || guest.Self.User != "guest" || guest.Host {
		t.Fatalf("guest snapshot: %+v", guest)
	}
	if !reflect.DeepEqual(guest.Hands, []Hand{{User: "guest"}, {User: "host"}}) || !reflect.DeepEqual(guest.DisplayNames, map[string]string{"guest": "Анна", "host": "Анна"}) {
		t.Fatalf("guest hands/names: %+v", guest)
	}
	data := controlJSON(t, ControlEvent{Event: "snapshot", Participation: &guest})
	for _, private := range []string{"participants", "participant_sid", "permissions", "PA_", "session_id", "session-", "Скрытое имя", "pending", "version", "epoch", "revision", "request_id"} {
		if strings.Contains(string(data), private) {
			t.Fatalf("guest leaked %q: %s", private, data)
		}
	}
	host := observers["host"].sync(t)
	if !host.Host || host.Participants == nil || !reflect.DeepEqual(*host.Participants, []ControlParticipant{{User: "guest", SID: "PA_guest", Permissions: MediaPermissions{Camera: true}}, {User: "unnamed", SID: "PA_unnamed", Permissions: MediaPermissions{Camera: true}}}) {
		t.Fatalf("host snapshot: %+v", host)
	}
	submitControl(t, observers["guest"].session, ControlRequest{Action: "set_hand", Raised: new(false)})
	submitControl(t, observers["host"].session, ControlRequest{Action: "set_permission", User: "guest", SID: "PA_guest", Source: "camera", Allowed: new(false)})
	if host.DisplayNames["guest"] != "Анна" || !(*host.Participants)[0].Permissions.Camera || !guest.Self.Hand {
		t.Fatal("state mutation changed prior snapshot")
	}
	closeControl(t, r, observers["guest"].session)
	left := observers["host"].sync(t)
	if left.Count != 2 || !reflect.DeepEqual(left.Roster, []string{"host", "unnamed"}) || !reflect.DeepEqual(left.Hands, []Hand{{User: "host"}}) || len(left.DisplayNames) != 1 || len(*left.Participants) != 1 {
		t.Fatalf("departed member remains visible: %+v", left)
	}
	if got := snapshot(nil, "guest"); got.Event != "error" || got.Error != "stale_session" || got.Participation != nil {
		t.Fatalf("missing self: %+v", got)
	}
}

func TestSnapshotHostAloneHasEmptyLists(t *testing.T) {
	r := controlRoom(t, "origin-1")
	h := observeControl(t, registerControl(t, r, testClaims("host", true, MediaPermissions{}), "PA_host", ""))
	p := h.activate(t)
	if p.Hands == nil || p.Participants == nil || *p.Participants == nil || len(*p.Participants) != 0 || p.DisplayNames != nil {
		t.Fatalf("host-alone snapshot: %+v", p)
	}
	data, err := json.Marshal(ControlEvent{Event: "snapshot", Participation: &p})
	if err != nil || !strings.Contains(string(data), `"raised_hands":[]`) || !strings.Contains(string(data), `"participants":[]`) || strings.Contains(string(data), "display_names") {
		t.Fatalf("empty lists JSON: %s %v", data, err)
	}
}

func TestRoomHostAllSourcesAndGuestDefaultsOnlyAfterActive(t *testing.T) {
	r := controlRoom(t, "origin-1")
	h := observeControl(t, registerControl(t, r, testClaims("host", true, MediaPermissions{}), "PA_host", ""))
	h.activate(t)
	h.waitPermissions(t, MediaPermissions{Microphone: true, Camera: true, Screen: true})
	defaults := MediaPermissions{Microphone: true, Screen: true}
	g := observeControl(t, registerControl(t, r, testClaims("guest", false, defaults), "PA_guest", ""))
	if p := h.sync(t); p.Count != 1 {
		t.Fatal("pre-ACTIVE participant visible")
	}
	submitControl(t, h.session, ControlRequest{Action: "set_permission", User: "guest", SID: "PA_guest", Source: "camera", Allowed: new(true)})
	if e := h.event(t, "error"); e.Error != "stale_session" {
		t.Fatalf("pre-ACTIVE target command: %+v", e)
	}
	if g.permissionsNow() != (MediaPermissions{}) {
		t.Fatal("pre-ACTIVE publication enabled")
	}
	g.activate(t)
	g.waitPermissions(t, defaults)
	if got := hostParticipant(t, h, "guest"); got.Permissions != defaults {
		t.Fatalf("guest defaults: %+v", got)
	}
}

func TestRoomReconnectRetainsDecisionsManualReplacementResetsTemporaryRightsAndHands(t *testing.T) {
	for _, source := range []string{"microphone", "camera", "screen"} {
		t.Run(source, func(t *testing.T) {
			n := newControlNetwork(t)
			h := observeControl(t, registerControl(t, n.origin, testClaims("host", true, MediaPermissions{}), "PA_host", ""))
			h.activate(t)
			defaults := MediaPermissions{Microphone: true, Camera: true, Screen: true}
			c := testClaims("guest", false, defaults)
			g := observeControl(t, registerControl(t, n.edge1, c, "PA_guest", n.pair1.session()))
			g.activate(t)
			permission := ControlRequest{Action: "set_permission", User: "guest", SID: "PA_guest", Source: source, Allowed: new(false)}
			submitControl(t, h.session, permission)
			h.event(t, "permissions_changed")
			submitControl(t, g.session, ControlRequest{Action: "set_hand", Raised: new(true)})
			g.event(t, "hand_changed")
			expected := defaults
			expected.set(source, false)
			closeControl(t, n.edge1, g.session)
			if p := h.sync(t); len(p.Hands) != 0 {
				t.Fatal("inactive hand remained in snapshot")
			}
			resumed := observeControl(t, registerControl(t, n.edge1, c, "PA_resumed", n.pair1.session()))
			if p := resumed.activate(t); !p.Self.Hand {
				t.Fatal("SDK reconnect lost hand")
			}
			resumed.waitPermissions(t, expected)
			closeControl(t, n.edge1, resumed.session)
			c.Session = "manual-second"
			manual := observeControl(t, registerControl(t, n.edge1, c, "PA_second", n.pair1.session()))
			if p := manual.activate(t); p.Self.Hand {
				t.Fatal("manual replacement retained hand")
			}
			manual.waitPermissions(t, expected)
			permission.SID, permission.Allowed = "PA_second", new(true)
			submitControl(t, h.session, permission)
			h.event(t, "permissions_changed")
			manual.waitPermissions(t, defaults)
			closeControl(t, n.edge1, manual.session)
			again := observeControl(t, registerControl(t, n.edge1, c, "PA_again", n.pair1.session()))
			again.activate(t)
			again.waitPermissions(t, defaults)
			closeControl(t, n.edge1, again.session)
			c.Session = "manual-third"
			c.Defaults = MediaPermissions{}
			third := observeControl(t, registerControl(t, n.edge1, c, "PA_third", n.pair1.session()))
			third.activate(t)
			third.waitPermissions(t, MediaPermissions{})
			closeControl(t, n.edge1, third.session)
			c.Session = "manual-fourth"
			c.Defaults = defaults
			fourth := observeControl(t, registerControl(t, n.edge1, c, "PA_fourth", n.pair1.session()))
			fourth.activate(t)
			fourth.waitPermissions(t, defaults)
		})
	}
}

func TestRoomIneffectiveDenialPersistsUntilRoomDestruction(t *testing.T) {
	for _, source := range []string{"microphone", "camera", "screen"} {
		t.Run(source, func(t *testing.T) {
			r := controlRoom(t, "origin-1")
			h := observeControl(t, registerControl(t, r, testClaims("host", true, MediaPermissions{}), "PA_host", ""))
			h.activate(t)
			c := testClaims("guest", false, MediaPermissions{})
			g := observeControl(t, registerControl(t, r, c, "PA_guest", ""))
			g.activate(t)
			submitControl(t, h.session, ControlRequest{Action: "set_permission", User: "guest", SID: "PA_guest", Source: source, Allowed: new(false)})
			// Sync is ordered after the ineffective assignment; there must be no delta.
			submitControl(t, h.session, ControlRequest{Action: "sync"})
			for {
				e := h.next(t)
				if e.Event == "permissions_changed" {
					t.Fatal("unchanged denial emitted delta")
				}
				if e.Event == "snapshot" {
					break
				}
			}
			closeControl(t, r, g.session)
			c.Session = "manual"
			c.Defaults.set(source, true)
			manual := observeControl(t, registerControl(t, r, c, "PA_manual", ""))
			manual.activate(t)
			if got := hostParticipant(t, h, "guest"); got.Permissions != (MediaPermissions{}) {
				t.Fatal("manual entry bypassed explicit ban")
			}
			r.Close()
			fresh := controlRoom(t, "origin-1")
			rebuilt := observeControl(t, registerControl(t, fresh, c, "PA_rebuilt", ""))
			rebuilt.activate(t)
			rebuilt.waitPermissions(t, c.Defaults)
		})
	}
}

func TestRoomHandsAuthorizationIdempotenceAndExactSessionAddressing(t *testing.T) {
	r := controlRoom(t, "origin-1")
	h := observeControl(t, registerControl(t, r, testClaims("host", true, MediaPermissions{}), "PA_host", ""))
	h.activate(t)
	c := testClaims("guest", false, MediaPermissions{})
	g := observeControl(t, registerControl(t, r, c, "PA_guest", ""))
	g.activate(t)
	command := func(node string, who *Ref, q ControlRequest) (bool, string) {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.commandState(node, who, q)
	}
	for i, raised := range []bool{true, true, false} {
		if changed, code := command("origin-1", g.session.who, ControlRequest{Action: "set_hand", Raised: new(raised)}); changed != (i != 1) || code != "" {
			t.Fatalf("hand assignment %d: %v %q", i, changed, code)
		}
	}
	permission := ControlRequest{Action: "set_permission", User: "host", SID: "PA_host", Source: "screen", Allowed: new(false)}
	for _, actor := range []*Ref{g.session.who, h.session.who} {
		if changed, code := command("origin-1", actor, permission); changed || code != "forbidden" {
			t.Fatalf("unauthorized rights: %v %q", changed, code)
		}
	}
	for _, actor := range []struct {
		node string
		who  *Ref
	}{
		{"edge-1", g.session.who}, {"origin-1", &Ref{UserId: c.User, SessionId: "stale-session", ParticipantSid: "PA_guest"}}, {"origin-1", &Ref{UserId: c.User, SessionId: c.Session, ParticipantSid: "PA_old"}},
	} {
		if changed, code := command(actor.node, actor.who, ControlRequest{Action: "set_hand", Raised: new(true)}); changed || code != "stale_session" {
			t.Fatalf("stale actor accepted: %v %q", changed, code)
		}
	}
	permission.User, permission.SID, permission.Allowed = "guest", "PA_guest", new(true)
	for i := range 2 {
		if changed, code := command("origin-1", h.session.who, permission); changed != (i == 0) || code != "" {
			t.Fatalf("permission assignment %d: %v %q", i, changed, code)
		}
	}
	if p := h.sync(t); len(p.Hands) != 0 {
		t.Fatal("lowering retained raised hand")
	}
}

func TestRoomConflictingJoinAndLateExactCloseCannotReplaceLiveTransport(t *testing.T) {
	n := newControlNetwork(t)
	h := observeControl(t, registerControl(t, n.origin, testClaims("host", true, MediaPermissions{}), "PA_host", ""))
	h.activate(t)
	c := testClaims("guest", false, MediaPermissions{Camera: true})
	old := observeControl(t, registerControl(t, n.edge1, c, "PA_old", n.pair1.session()))
	old.activate(t)
	if _, err := n.edge1.Register(context.Background(), c, "PA_conflict", n.pair1.session()); err == nil {
		t.Fatal("conflicting local registration replaced live SID")
	}
	conflict := c
	conflict.Session = "conflicting-session"
	other := observeControl(t, registerControl(t, n.edge2, conflict, "PA_conflict", n.pair2.session()))
	other.session.Activate()
	other.session.Writable()
	awaitControl(t, other.disconnected)
	if got := hostParticipant(t, h, "guest"); got.SID != "PA_old" {
		t.Fatal("late conflicting Joined replaced active session")
	}
	oldRef := *old.session.who
	closeControl(t, n.edge1, old.session)
	c.Session = "manual-new"
	fresh := observeControl(t, registerControl(t, n.edge2, c, "PA_new", n.pair2.session()))
	fresh.activate(t)
	if err := n.edge2.CloseTransport(context.Background(), c.User, oldRef.SessionId, "PA_new"); err != nil {
		t.Fatal(err)
	}
	if err := n.edge1.CloseTransport(context.Background(), c.User, oldRef.SessionId, oldRef.ParticipantSid); err != nil {
		t.Fatal(err)
	}
	late := wireFrame(t, &EdgeMessage{Payload: &EdgeMessage_Left{Left: &oldRef}})
	if err := n.pair1.origin.Receive(late); err != nil {
		t.Fatal(err)
	}
	wrongSession := *fresh.session.who
	wrongSession.SessionId = oldRef.SessionId
	if err := n.pair2.origin.Receive(wireFrame(t, &EdgeMessage{Payload: &EdgeMessage_Left{Left: &wrongSession}})); err != nil {
		t.Fatal(err)
	}
	staleHand := wireFrame(t, &EdgeMessage{Payload: &EdgeMessage_SetHand{SetHand: &SetHand{Actor: &oldRef, Raised: true}}})
	if err := n.pair1.origin.Receive(staleHand); err != nil {
		t.Fatal(err)
	}
	submitControl(t, h.session, ControlRequest{Action: "set_permission", User: "guest", SID: "PA_old", Source: "camera", Allowed: new(false)})
	if e := h.event(t, "error"); e.Error != "stale_session" {
		t.Fatalf("old target accepted: %+v", e)
	}
	if got := hostParticipant(t, h, "guest"); got.SID != "PA_new" || !got.Permissions.Camera {
		t.Fatalf("stale command/close modified successor: %+v", got)
	}
	if p := fresh.sync(t); p.Self.Hand || !fresh.session.Live() {
		t.Fatal("late events affected successor")
	}
}

func TestRoomHostTargetCannotBypassAnotherHostsExplicitBan(t *testing.T) {
	r := controlRoom(t, "origin-1")
	h := observeControl(t, registerControl(t, r, testClaims("host", true, MediaPermissions{}), "PA_host", ""))
	h.activate(t)
	c := testClaims("target", true, MediaPermissions{})
	target := observeControl(t, registerControl(t, r, c, "PA_target", ""))
	target.activate(t)
	submitControl(t, h.session, ControlRequest{Action: "set_permission", User: c.User, SID: "PA_target", Source: "microphone", Allowed: new(false)})
	h.event(t, "permissions_changed")
	expected := MediaPermissions{Camera: true, Screen: true}
	target.waitPermissions(t, expected)
	closeControl(t, r, target.session)
	resumed := observeControl(t, registerControl(t, r, c, "PA_resumed", ""))
	resumed.activate(t)
	resumed.waitPermissions(t, expected)
	closeControl(t, r, resumed.session)
	c.Session = "manual-target"
	manual := observeControl(t, registerControl(t, r, c, "PA_manual", ""))
	manual.activate(t)
	manual.waitPermissions(t, expected)
	if got := hostParticipant(t, h, c.User); got.Permissions != expected {
		t.Fatalf("host target bypassed ban: %+v", got)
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
