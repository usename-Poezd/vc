package audio

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestSnapshotRosterActivityAndPrivacy(t *testing.T) {
	sessions := []SessionState{
		{Admission: Admission{User: "guest", DisplayName: "Анна"}, SID: "PA_guest", Active: true},
		{Admission: Admission{User: "absent", DisplayName: "Скрытое имя"}, SID: "PA_absent"},
		{Admission: Admission{User: "host", Host: true, DisplayName: "Анна"}, SID: "PA_host", Active: true},
		{Admission: Admission{User: "unnamed"}, SID: "PA_unnamed", Active: true},
	}
	guest := snapshot("epoch", 1, sessions, "guest", "PA_guest", "", "").Participation
	if !reflect.DeepEqual(guest.Roster, []string{"guest", "host", "unnamed"}) || guest.Count != len(guest.Roster) {
		t.Fatalf("guest roster: %+v", guest)
	}
	if !reflect.DeepEqual(guest.DisplayNames, map[string]string{"guest": "Анна", "host": "Анна"}) {
		t.Fatalf("guest names: %+v", guest.DisplayNames)
	}
	data, err := json.Marshal(guest)
	if err != nil {
		t.Fatal(err)
	}
	for _, private := range []string{"participants", "participant_sid", "permissions", "PA_", "Скрытое имя"} {
		if strings.Contains(string(data), private) {
			t.Fatalf("guest leaked %q: %s", private, data)
		}
	}
	host := snapshot("epoch", 1, sessions, "host", "PA_host", "", "").Participation
	if !reflect.DeepEqual(host.Roster, guest.Roster) || !reflect.DeepEqual(host.DisplayNames, guest.DisplayNames) || host.Participants == nil || len(*host.Participants) != 2 || (*host.Participants)[0].User != "guest" {
		t.Fatalf("host composition: %+v", host)
	}
	sessions[0].Active = false
	left := snapshot("epoch", 2, sessions, "guest", "PA_guest", "", "").Participation
	if !reflect.DeepEqual(left.Roster, []string{"host", "unnamed"}) || left.Count != 2 || !reflect.DeepEqual(left.DisplayNames, map[string]string{"host": "Анна"}) {
		t.Fatalf("departed self remains: %+v", left)
	}
	sessions[2].Active = false
	sessions[3].Active = false
	empty := snapshot("epoch", 3, sessions, "guest", "PA_guest", "", "").Participation
	if empty.Roster == nil || len(empty.Roster) != 0 || empty.Count != 0 {
		t.Fatalf("empty roster: %+v", empty)
	}
	data, err = json.Marshal(empty)
	if err != nil || !strings.Contains(string(data), `"roster":[]`) || strings.Contains(string(data), `"display_names"`) || empty.DisplayNames != nil {
		t.Fatalf("empty roster JSON: %s, %v", data, err)
	}
}

func controlBool(value bool) *bool { return &value }

func authorityAdmission(user, node string, generation uint64, host bool, defaults MediaPermissions) Admission {
	return Admission{Version: 1, Meeting: "meeting", User: user, Join: "join-" + user, Node: node, Origin: "origin-1", Generation: generation, Host: host, Defaults: defaults}
}

func authorityJoin(t *testing.T, a *Authority, ad Admission, sid string) {
	t.Helper()
	if code := a.admit(ad, sid); code != "" {
		t.Fatalf("admit %s: %s", ad.User, code)
	}
	// Admission reserves a session; only the transport's active roster makes
	// it visible. Preserve other live transports on this node.
	var roster []SessionState
	for _, state := range a.states() {
		if state.Admission.Node == ad.Node && (state.Active || state.Admission.User == ad.User && state.SID == sid) {
			state.Active = true
			roster = append(roster, state)
		}
	}
	a.reconcile(ad.Node, roster)
}

func authorityCommand(t *testing.T, a *Authority, node, user, sid string, request ControlRequest) {
	t.Helper()
	if code := a.command(node, user, sid, a.Epoch, request); code != "" {
		t.Fatalf("%s by %s: %s", request.Action, user, code)
	}
}

func authoritySnapshot(a *Authority, user, sid string) ControlSnapshot {
	epoch, revision, states := a.view()
	return snapshot(epoch, revision, states, user, sid, "", "")
}

func authorityParticipant(t *testing.T, a *Authority, user string) ControlParticipant {
	t.Helper()
	view := authoritySnapshot(a, "host", "PA_host")
	if view.Participation == nil || view.Participation.Participants == nil {
		t.Fatal("host did not receive participant permissions")
	}
	for _, participant := range *view.Participation.Participants {
		if participant.User == user {
			return participant
		}
	}
	t.Fatalf("participant %s absent from host snapshot", user)
	return ControlParticipant{}
}

func TestAuthorityHostAllSourcesAndGuestDefaults(t *testing.T) {
	a := NewAuthority("meeting")
	t.Cleanup(a.Close)
	authorityJoin(t, a, authorityAdmission("host", "origin-1", 1, true, MediaPermissions{}), "PA_host")
	defaults := MediaPermissions{Microphone: true, Screen: true}
	authorityJoin(t, a, authorityAdmission("guest", "edge-1", 1, false, defaults), "PA_guest")
	guest := authorityParticipant(t, a, "guest")
	if guest.Permissions != defaults || !guest.Pending {
		t.Fatalf("guest defaults/application state: %+v", guest)
	}
	for _, state := range a.states() {
		if state.Admission.User == "host" && state.Permissions != (MediaPermissions{Microphone: true, Camera: true, Screen: true}) {
			t.Fatalf("host lacks publication rights: %+v", state.Permissions)
		}
	}
	view := authoritySnapshot(a, "guest", "PA_guest")
	if view.Participation == nil || view.Participation.Host || view.Participation.Count != 2 || view.Participation.Participants != nil {
		t.Fatalf("guest presence/privacy snapshot: %+v", view)
	}
}

func TestAuthorityManualJoinPreservesFalseResetsTrueWhileResumePreserves(t *testing.T) {
	for _, source := range []string{"microphone", "camera", "screen"} {
		t.Run(source, func(t *testing.T) {
			a := NewAuthority("meeting")
			t.Cleanup(a.Close)
			authorityJoin(t, a, authorityAdmission("host", "origin-1", 1, true, MediaPermissions{}), "PA_host")
			defaults := MediaPermissions{Microphone: true, Camera: true, Screen: true}
			guest := authorityAdmission("guest", "edge-1", 1, false, defaults)
			authorityJoin(t, a, guest, "PA_guest")
			deny := ControlRequest{Version: 1, ID: "deny", Action: "set_permission", User: "guest", SID: "PA_guest", Source: source, Allowed: controlBool(false)}
			authorityCommand(t, a, "origin-1", "host", "PA_host", deny)
			expected := defaults
			switch source {
			case "microphone":
				expected.Microphone = false
			case "camera":
				expected.Camera = false
			case "screen":
				expected.Screen = false
			}
			a.reconcile("edge-1", nil)
			authorityJoin(t, a, guest, "PA_guest")
			if got := authorityParticipant(t, a, "guest").Permissions; got != expected {
				t.Fatalf("resume lost denial: %+v", got)
			}
			guest.Generation++
			guest.Join = "manual-2"
			authorityJoin(t, a, guest, "PA_second")
			if got := authorityParticipant(t, a, "guest").Permissions; got != expected {
				t.Fatalf("manual admission lost denial: %+v", got)
			}

			// An explicit allow removes the persistent false override. The allow
			// itself survives SDK resume, but not a subsequent manual admission.
			allow := deny
			allow.ID, allow.SID, allow.Allowed = "allow", "PA_second", controlBool(true)
			authorityCommand(t, a, "origin-1", "host", "PA_host", allow)
			a.reconcile("edge-1", nil)
			authorityJoin(t, a, guest, "PA_second")
			if got := authorityParticipant(t, a, "guest").Permissions; got != defaults {
				t.Fatalf("resume reset explicit allow: %+v", got)
			}
			guest.Generation++
			guest.Join, guest.Defaults = "manual-3", MediaPermissions{}
			authorityJoin(t, a, guest, "PA_third")
			if got := authorityParticipant(t, a, "guest").Permissions; got != (MediaPermissions{}) {
				t.Fatalf("manual admission retained explicit allow: %+v", got)
			}
		})
	}
}

func TestAuthorityHandsAuthorizationAndRequestIdempotence(t *testing.T) {
	a := NewAuthority("meeting")
	t.Cleanup(a.Close)
	authorityJoin(t, a, authorityAdmission("host", "origin-1", 1, true, MediaPermissions{}), "PA_host")
	authorityJoin(t, a, authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{}), "PA_guest")
	raise := ControlRequest{Version: 1, ID: "raise", Action: "set_hand", Raised: controlBool(true)}
	authorityCommand(t, a, "edge-1", "guest", "PA_guest", raise)
	before := authoritySnapshot(a, "guest", "PA_guest")
	authorityCommand(t, a, "edge-1", "guest", "PA_guest", raise)
	after := authoritySnapshot(a, "guest", "PA_guest")
	if before.Revision != after.Revision || after.Participation == nil || !after.Participation.Self.Hand || len(after.Participation.Hands) != 1 || after.Participation.Hands[0].User != "guest" {
		t.Fatalf("hand assignment/retry changed state incorrectly: %+v", after)
	}
	conflict := raise
	conflict.Raised = controlBool(false)
	if code := a.command("edge-1", "guest", "PA_guest", a.Epoch, conflict); code != "invalid_request" {
		t.Fatalf("conflicting request ID: %q", code)
	}
	permission := ControlRequest{Version: 1, ID: "unauthorized", Action: "set_permission", User: "host", SID: "PA_host", Source: "screen", Allowed: controlBool(false)}
	if code := a.command("edge-1", "guest", "PA_guest", a.Epoch, permission); code != "forbidden" {
		t.Fatalf("guest changed another participant: %q", code)
	}
	permission.ID = "host-self-target"
	if code := a.command("origin-1", "host", "PA_host", a.Epoch, permission); code != "forbidden" {
		t.Fatalf("host self-target control changed host rights: %q", code)
	}
	for _, call := range []struct{ node, user, sid, epoch string }{
		{"origin-1", "guest", "PA_guest", a.Epoch},
		{"edge-1", "guest", "PA_old", a.Epoch},
		{"edge-1", "absent", "PA_guest", a.Epoch},
	} {
		if code := a.command(call.node, call.user, call.sid, call.epoch, raise); code != "stale_session" {
			t.Fatalf("spoofed hand actor accepted: %+v: %q", call, code)
		}
	}
	if code := a.command("edge-1", "guest", "PA_guest", "old-epoch", raise); code != "stale_revision" {
		t.Fatalf("old room command: %q", code)
	}
	lower := raise
	lower.ID, lower.Raised = "lower", controlBool(false)
	authorityCommand(t, a, "edge-1", "guest", "PA_guest", lower)
	if view := authoritySnapshot(a, "host", "PA_host"); len(view.Participation.Hands) != 0 {
		t.Fatal("lowering hand retained raised entry")
	}
}

func TestAuthorityGenerationAndTargetSIDFenceReplacedSessions(t *testing.T) {
	a := NewAuthority("meeting")
	t.Cleanup(a.Close)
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
	} {
		if code := a.admit(stale.ad, stale.sid); code != "stale_session" {
			t.Fatalf("stale replacement accepted: %+v: %q", stale, code)
		}
	}
	// A full SDK reconnect reuses its admission but has a fresh transport SID.
	// Preserve permissions and reject a replay by the retired transport.
	allow := ControlRequest{Version: 1, ID: "allow", Action: "set_permission", User: "guest", SID: "PA_new", Source: "camera", Allowed: controlBool(true)}
	authorityCommand(t, a, "origin-1", "host", "PA_host", allow)
	authorityJoin(t, a, next, "PA_resumed")
	if code := a.admit(next, "PA_new"); code != "stale_session" {
		t.Fatalf("retired SDK transport replaced its successor: %q", code)
	}
	request := ControlRequest{Version: 1, ID: "stale-target", Action: "set_permission", User: "guest", SID: "PA_new", Source: "camera", Allowed: controlBool(false)}
	if code := a.command("origin-1", "host", "PA_host", a.Epoch, request); code != "stale_session" {
		t.Fatalf("old target SID modified replacement: %q", code)
	}
	if got := authorityParticipant(t, a, "guest"); got.SID != "PA_resumed" || got.Permissions != (MediaPermissions{Camera: true}) {
		t.Fatalf("replacement changed: %+v", got)
	}
}

func TestAuthorityReconciliationAcknowledgesApplicationAndRemovesDepartedHands(t *testing.T) {
	a := NewAuthority("meeting")
	t.Cleanup(a.Close)
	authorityJoin(t, a, authorityAdmission("host", "origin-1", 1, true, MediaPermissions{}), "PA_host")
	guest := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{Microphone: true})
	authorityJoin(t, a, guest, "PA_guest")
	authorityCommand(t, a, "edge-1", "guest", "PA_guest", ControlRequest{Version: 1, ID: "hand", Action: "set_hand", Raised: controlBool(true)})
	a.reconcile("edge-1", []SessionState{{Admission: guest, SID: "PA_guest", Active: true, Confirmed: true, Applied: guest.Defaults}})
	if got := authorityParticipant(t, a, "guest"); got.Pending || got.Permissions != guest.Defaults {
		t.Fatalf("application acknowledgement did not settle permissions: %+v", got)
	}
	a.reconcile("edge-1", nil)
	view := authoritySnapshot(a, "host", "PA_host")
	if view.Participation.Count != 1 || len(view.Participation.Hands) != 0 || len(*view.Participation.Participants) != 0 {
		t.Fatalf("departed remote retained presence/hand: %+v", view.Participation)
	}
}

func TestAuthorityRoomResetClearsOverridesAndEndRemainsTerminal(t *testing.T) {
	a := NewAuthority("meeting")
	host := authorityAdmission("host", "origin-1", 1, true, MediaPermissions{})
	guest := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{Microphone: true})
	authorityJoin(t, a, host, "PA_host")
	authorityJoin(t, a, guest, "PA_guest")
	deny := ControlRequest{Version: 1, ID: "deny", Action: "set_permission", User: "guest", SID: "PA_guest", Source: "microphone", Allowed: controlBool(false)}
	authorityCommand(t, a, "origin-1", "host", "PA_host", deny)
	oldEpoch := a.Epoch
	a.Close()
	fresh := NewAuthority("meeting")
	t.Cleanup(fresh.Close)
	authorityJoin(t, fresh, host, "PA_host")
	authorityJoin(t, fresh, guest, "PA_guest")
	if fresh.Epoch == oldEpoch || authorityParticipant(t, fresh, "guest").Permissions != guest.Defaults {
		t.Fatal("recreated room retained old epoch/false override")
	}
	if code := fresh.command("origin-1", "host", "PA_host", oldEpoch, deny); code != "stale_revision" {
		t.Fatalf("old room command crossed reset: %q", code)
	}
	checkRevoked := func() {
		t.Helper()
		states := fresh.states()
		if len(states) != 2 {
			t.Fatal("end removed a listening session")
		}
		for _, state := range states {
			if state.Permissions != (MediaPermissions{}) {
				t.Fatalf("ended room retained %s publication: %+v", state.Admission.User, state.Permissions)
			}
		}
	}
	fresh.End()
	checkRevoked()
	if view := authoritySnapshot(fresh, "guest", "PA_guest"); view.Participation == nil || view.Participation.Count != 2 {
		t.Fatal("ending forcibly removed existing listening participants")
	}
	if code := fresh.command("origin-1", "host", "PA_host", fresh.Epoch, deny); code != "meeting_ended" {
		t.Fatalf("ended room accepted control: %q", code)
	}
	guest.Generation++
	if code := fresh.admit(guest, "PA_new"); code != "meeting_ended" {
		t.Fatalf("ended room accepted admission: %q", code)
	}
	fresh.reconcile("edge-1", []SessionState{{Admission: guest, SID: "PA_guest", Active: true, Confirmed: true, Applied: guest.Defaults}})
	fresh.reconcile("origin-1", []SessionState{{Admission: host, SID: "PA_host", Active: true, Confirmed: true, Applied: MediaPermissions{true, true, true}}})
	checkRevoked()
}

func TestControlInvalidTypesPreserveOnlyValidCorrelationIDs(t *testing.T) {
	for _, tc := range []struct {
		name, data, id string
	}{
		{"raised string", `{"version":1,"request_id":"hand-string","action":"set_hand","raised":"true"}`, "hand-string"},
		{"raised number", `{"version":1,"request_id":"hand-number","action":"set_hand","raised":1}`, "hand-number"},
		{"allowed string", `{"version":1,"request_id":"permission-string","action":"set_permission","user_id":"guest","participant_sid":"PA_guest","source":"camera","allowed":"false"}`, "permission-string"},
		{"allowed number", `{"version":1,"request_id":"permission-number","action":"set_permission","user_id":"guest","participant_sid":"PA_guest","source":"camera","allowed":0}`, "permission-number"},
		{"version string", `{"version":"1","request_id":"version-string","action":"sync"}`, "version-string"},
		{"action number", `{"version":1,"request_id":"action-number","action":7}`, "action-number"},
		{"maximum ID", `{"version":1,"request_id":"` + strings.Repeat("x", 128) + `","action":"set_hand","raised":"true"}`, strings.Repeat("x", 128)},
		{"empty ID", `{"version":1,"request_id":"","action":"set_hand","raised":"true"}`, ""},
		{"overlong ID", `{"version":1,"request_id":"` + strings.Repeat("x", 129) + `","action":"set_hand","raised":"true"}`, ""},
		{"numeric ID", `{"version":1,"request_id":123,"action":"set_hand","raised":"true"}`, ""},
		{"boolean ID", `{"version":1,"request_id":true,"action":"set_hand","raised":"true"}`, ""},
		{"null ID", `{"version":1,"request_id":null,"action":"set_hand","raised":"true"}`, ""},
		{"object ID", `{"version":1,"request_id":{"value":"x"},"action":"set_hand","raised":"true"}`, ""},
		{"array ID", `{"version":1,"request_id":["x"],"action":"set_hand","raised":"true"}`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request, err := parseControl([]byte(tc.data))
			if err == nil || err.Error() != "invalid_request" {
				t.Fatalf("malformed request did not return invalid_request: %v", err)
			}
			if request.ID != tc.id {
				t.Fatalf("invalid-request correlation ID = %q, want %q", request.ID, tc.id)
			}
		})
	}
}

func TestControlRequestStrictValidation(t *testing.T) {
	for _, data := range []string{
		`{"version":1,"request_id":"sync","action":"sync"}`,
		`{"version":1,"request_id":"hand","action":"set_hand","raised":false}`,
		`{"version":1,"request_id":"permission","action":"set_permission","user_id":"guest","participant_sid":"PA_guest","source":"screen","allowed":false}`,
	} {
		if _, err := parseControl([]byte(data)); err != nil {
			t.Fatalf("valid control rejected: %s: %v", data, err)
		}
	}
	for _, data := range []string{
		`null`, `[]`, `{}`,
		`{"version":1,"version":1,"request_id":"x","action":"sync"}`,
		`{"Version":1,"request_id":"x","action":"sync"}`,
		`{"version":1,"request_id":"x","action":"sync","extra":false}`,
		`{"version":1,"request_id":"x","action":"sync","raised":false}`,
		`{"version":1,"request_id":"x","action":"set_hand"}`,
		`{"version":1,"request_id":"x","action":"set_hand","raised":null}`,
		`{"version":1,"request_id":"x","action":"set_hand","raised":true,"user_id":"host"}`,
		`{"version":1,"request_id":"x","action":"set_permission","user_id":"guest","participant_sid":"PA_guest","source":"audio","allowed":true}`,
		`{"version":1,"request_id":"x","action":"set_permission","user_id":"guest","participant_sid":"TR_guest","source":"camera","allowed":true}`,
		`{"version":1,"request_id":"x","action":"set_permission","user_id":"guest","participant_sid":"PA_guest","source":"camera"}`,
		`{"version":1,"request_id":"x","action":"sync"}{}`,
		`{"version":1,"request_id":"","action":"sync"}`,
		`{"version":1,"request_id":"` + strings.Repeat("a", 129) + `","action":"sync"}`,
		strings.Repeat(" ", 4097),
	} {
		if _, err := parseControl([]byte(data)); err == nil {
			t.Fatalf("invalid control accepted: %s", data)
		}
	}
}
