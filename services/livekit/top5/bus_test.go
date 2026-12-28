package audio

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

func busJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func awaitBus(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for room control operation")
	}
}

func TestConnectRejectsInvalidConfiguration(t *testing.T) {
	for _, c := range []struct{ node, endpoint, password, ca string }{
		{"edge.*", "nats://127.0.0.1:4222", "secret", ""},
		{"edge-1", "nats://127.0.0.1:4222", "", ""},
		{"edge-1", "nats://user:pass@127.0.0.1:4222", "secret", ""},
		{"edge-1", "nats://127.0.0.1:4222/", "secret", ""},
		{"edge-1", "nats://127.0.0.1:4222?", "secret", ""},
		{"edge-1", "nats://127.0.0.1:4222#fragment", "secret", ""},
		{"edge-1", "https://127.0.0.1:4222", "secret", ""},
		{"edge-1", "tls://127.0.0.1:4222", "secret", ""},
		{"edge-1", "nats://127.0.0.1:4222", "secret", "/unread/ca"},
	} {
		if b, err := Connect(c.node, c.endpoint, c.password, c.ca); err == nil {
			b.Close()
			t.Fatalf("invalid connection settings accepted: %+v", c)
		}
	}
}

// Use a real broker and per-node subjects, without adding a NATS server
// dependency to the production LiveKit module.
func startControlNATS(t *testing.T, port string) (string, func()) {
	t.Helper()
	binary, err := exec.LookPath("nats-server")
	if err != nil {
		t.Skip("NATS integration requires nats-server on PATH")
	}
	config := fmt.Sprintf(`listen: "127.0.0.1:%s"
authorization {
  users: [
    {user: "audio-edge-1", password: "secret", permissions: {
      publish: {allow: ["roomctl.api.admit.edge-1", "roomctl.origin-1.from.edge-1", "roomctl.edge-1.from.edge-1"]}
      subscribe: {allow: ["roomctl.edge-1.from.*", "roomctl.edge-1.lifecycle", "roomctl.edge-1.occupancy", "_INBOX.permissions.edge-1.>"]}
      allow_responses: {max: 1, expires: "5s"}
    }},
    {user: "audio-origin-1", password: "secret", permissions: {
      publish: {allow: ["roomctl.api.admit.origin-1", "roomctl.edge-1.from.origin-1", "roomctl.origin-1.from.origin-1"]}
      subscribe: {allow: ["roomctl.origin-1.from.*", "roomctl.origin-1.lifecycle", "roomctl.origin-1.occupancy", "_INBOX.permissions.origin-1.>"]}
      allow_responses: {max: 1, expires: "5s"}
    }},
    {user: "api", password: "secret", permissions: {
      publish: {allow: ["roomctl.edge-1.lifecycle", "roomctl.origin-1.lifecycle", "roomctl.edge-1.occupancy", "roomctl.origin-1.occupancy", "_INBOX.permissions.edge-1.>", "_INBOX.permissions.origin-1.>"]}
      subscribe: {allow: ["roomctl.api.admit.edge-1", "roomctl.api.admit.origin-1", "_INBOX.api.>"]}
    }}
  ]
}
`, port)
	path := filepath.Join(t.TempDir(), "nats.conf")
	if err := os.WriteFile(path, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(binary, "-c", path)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited, ready := make(chan struct{}), make(chan string, 1)
	var processErr error
	go func() { processErr = cmd.Wait(); close(exited) }()
	var once sync.Once
	stop := func() { once.Do(func() { _ = cmd.Process.Kill(); <-exited }) }
	t.Cleanup(stop)
	go func() {
		scanner := bufio.NewScanner(stderr)
		for scanner.Scan() {
			if _, address, ok := strings.Cut(scanner.Text(), "Listening for client connections on "); ok {
				select {
				case ready <- "nats://" + strings.TrimSpace(address):
				default:
				}
			}
		}
	}()
	select {
	case endpoint := <-ready:
		return endpoint, stop
	case <-exited:
		t.Fatalf("NATS exited before listening: %v", processErr)
	case <-time.After(4 * time.Second):
		t.Fatal("NATS did not begin listening")
	}
	return "", stop
}

func controlAPI(t *testing.T, endpoint string, admissions ...Admission) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(endpoint, nats.UserInfo("api", "secret"), nats.CustomInboxPrefix("_INBOX.api"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	for _, node := range []string{"edge-1", "origin-1"} {
		_, err := nc.Subscribe("roomctl.api.admit."+node, func(msg *nats.Msg) {
			var request struct {
				Version int    `json:"version"`
				Meeting string `json:"meeting_id"`
				User    string `json:"user_id"`
				Join    string `json:"join_id"`
				Node    string `json:"node_id"`
			}
			if json.Unmarshal(msg.Data, &request) == nil && request.Version == 1 {
				for _, ad := range admissions {
					if request.Meeting == ad.Meeting && request.User == ad.User && request.Join == ad.Join && request.Node == ad.Node && msg.Subject == "roomctl.api.admit."+ad.Node {
						data, err := json.Marshal(ad)
						if err == nil {
							_ = msg.Respond(data)
							return
						}
					}
				}
			}
			_ = msg.Respond([]byte("denied"))
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := nc.FlushTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
	return nc
}

func controlBus(t *testing.T, endpoint, node string) *Bus {
	t.Helper()
	b, err := Connect(node, endpoint, "secret", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	return b
}

func busAdmit(t *testing.T, b *Bus, ad Admission, sid string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := b.Admit(ctx, ad.Meeting, ad.User, ad.Join, sid); err != nil {
		t.Fatalf("admit %s: %v", ad.User, err)
	}
}

func busPermissions(s *LocalSession) MediaPermissions {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.State.Applied
}

func busControl(t *testing.T, s *LocalSession, request ControlRequest) {
	t.Helper()
	s.Control(busJSON(t, request))
}

func awaitControlReply(t *testing.T, replies <-chan ControlSnapshot, id string) ControlSnapshot {
	t.Helper()
	timer := time.NewTimer(4 * time.Second)
	defer timer.Stop()
	for {
		select {
		case reply := <-replies:
			if reply.ID == id {
				return reply
			}
		case <-timer.C:
			t.Fatalf("no correlated control reply for %s", id)
			return ControlSnapshot{}
		}
	}
}

func TestBusNATSAdmissionControlReconciliationAndRemoteLiveness(t *testing.T) {
	endpoint, _ := startControlNATS(t, "-1")
	host := authorityAdmission("host", "origin-1", 1, true, MediaPermissions{})
	guest := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{})
	controlAPI(t, endpoint, host, guest)
	origin := controlBus(t, endpoint, "origin-1")
	edge := controlBus(t, endpoint, "edge-1")
	a := origin.BindRoom("meeting")
	edge.BindRoom("meeting")
	busAdmit(t, origin, host, "PA_host")
	hostReplies := make(chan ControlSnapshot, 256)
	h := origin.Attach("meeting", "host", "PA_host", func(MediaPermissions) bool { return true }, func(v ControlSnapshot) { hostReplies <- v })
	if h == nil {
		t.Fatal("admitted host did not attach")
	}
	origin.reconcile()
	busAdmit(t, edge, guest, "PA_guest")
	// API admission is not transport presence: a guest still connecting must
	// not appear in the host's roster or raise a hand.
	if view := authoritySnapshot(a, "host", "PA_host"); view.Participation == nil || view.Participation.Count != 1 {
		t.Fatalf("unattached reservation counted as participant: %+v", view)
	}
	guestReplies := make(chan ControlSnapshot, 256)
	g := edge.Attach("meeting", "guest", "PA_guest", func(MediaPermissions) bool { return true }, func(v ControlSnapshot) { guestReplies <- v })
	if g == nil {
		t.Fatal("admitted guest did not attach")
	}
	edge.reconcile()
	if !origin.HasRemote("meeting") {
		t.Fatal("active edge participant does not keep Origin room alive")
	}
	busControl(t, h, ControlRequest{Version: 1, ID: "allow", Action: "set_permission", User: "guest", SID: "PA_guest", Source: "microphone", Allowed: controlBool(true)})
	if reply := awaitControlReply(t, hostReplies, "allow"); reply.Error != "" {
		t.Fatalf("host control rejected: %+v", reply)
	}
	edge.reconcile()
	if got := busPermissions(g); got != (MediaPermissions{Microphone: true}) {
		t.Fatalf("edge did not apply Origin permission: %+v", got)
	}
	edge.reconcile()
	if participant := authorityParticipant(t, a, "guest"); participant.Pending {
		t.Fatal("applied edge revision remains pending")
	}
	busControl(t, g, ControlRequest{Version: 1, ID: "hand", Action: "set_hand", Raised: controlBool(true)})
	if reply := awaitControlReply(t, guestReplies, "hand"); reply.Error != "" || reply.Participation == nil || !reply.Participation.Self.Hand || reply.Participation.Count != 2 {
		t.Fatalf("guest hand/presence response: %+v", reply)
	}
	// Model a lost delivery by changing authoritative state without projecting
	// it to the edge. Full reconciliation must repair the missed command.
	authorityCommand(t, a, "origin-1", "host", "PA_host", ControlRequest{Version: 1, ID: "missed", Action: "set_permission", User: "guest", SID: "PA_guest", Source: "microphone", Allowed: controlBool(false)})
	edge.reconcile()
	if got := busPermissions(g); got != (MediaPermissions{}) {
		t.Fatalf("lost command was not reconciled: %+v", got)
	}
	g.Close()
	edge.reconcile()
	if origin.HasRemote("meeting") {
		t.Fatal("departed edge participant keeps Origin room alive")
	}
	view := authoritySnapshot(a, "host", "PA_host")
	if view.Participation.Count != 1 || len(view.Participation.Hands) != 0 {
		t.Fatalf("reconciled departure retained presence/hand: %+v", view.Participation)
	}
}

func TestBusPushesTracklessJoinAndLeaveWithoutEdgeReconciliation(t *testing.T) {
	endpoint, _ := startControlNATS(t, "-1")
	host := authorityAdmission("host", "origin-1", 1, true, MediaPermissions{})
	guest := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{})
	host.DisplayName = "Анна"
	guest.DisplayName = "Анна"
	controlAPI(t, endpoint, host, guest)
	origin := controlBus(t, endpoint, "origin-1")
	edge := controlBus(t, endpoint, "edge-1")
	a := origin.BindRoom("meeting")
	edge.BindRoom("meeting")
	busAdmit(t, edge, guest, "PA_guest")
	replies := make(chan ControlSnapshot, 64)
	g := edge.Attach("meeting", "guest", "PA_guest", func(MediaPermissions) bool { return true }, func(v ControlSnapshot) { replies <- v })
	edge.reconcile()
	// Prevent the repair path from hiding missing pushes, independent of timing.
	edge.reconcileMu.Lock()
	defer edge.reconcileMu.Unlock()
	awaitRoster := func(after uint64, want string) uint64 {
		t.Helper()
		timer := time.NewTimer(4 * time.Second)
		defer timer.Stop()
		for {
			select {
			case v := <-replies:
				if v.Revision > after && v.Participation != nil && strings.Join(v.Participation.Roster, ",") == want {
					if v.Participation.Participants != nil || v.Participation.Host || v.ID != "" {
						t.Fatal("guest push included private controls or a request ID")
					}
					if len(v.Participation.DisplayNames) != len(v.Participation.Roster) {
						t.Fatalf("names retained departed IDs or lost active IDs: %+v", v.Participation)
					}
					for _, user := range v.Participation.Roster {
						if v.Participation.DisplayNames[user] != "Анна" {
							t.Fatalf("Edge lost name for %s: %+v", user, v.Participation.DisplayNames)
						}
					}
					data := string(busJSON(t, v))
					for _, private := range []string{"participant_sid", "permissions", "PA_"} {
						if strings.Contains(data, private) {
							t.Fatalf("guest push leaked %q: %s", private, data)
						}
					}
					if busPermissions(g) != (MediaPermissions{}) {
						t.Fatal("display name granted guest publication rights")
					}
					return v.Revision
				}
			case <-timer.C:
				t.Fatalf("no Edge push for roster %s", want)
			}
		}
	}
	busAdmit(t, origin, host, "PA_host")
	h := origin.Attach("meeting", "host", "PA_host", func(MediaPermissions) bool { return true }, nil)
	joined := awaitRoster(0, "guest,host")
	view := authoritySnapshot(a, "host", "PA_host").Participation
	if view.DisplayNames["guest"] != "Анна" || view.DisplayNames["host"] != "Анна" || view.Participants == nil || len(*view.Participants) != 1 || (*view.Participants)[0].SID != "PA_guest" {
		t.Fatalf("Origin lost names or identity-based controls: %+v", view)
	}
	h.Close()
	awaitRoster(joined, "guest")
}

func TestBusProjectionRetriesApplicationAndRejectsStaleSessionOrRevision(t *testing.T) {
	ad := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{})
	b := &Bus{sessions: make(map[string]map[string]*LocalSession)}
	ready := false
	var applied MediaPermissions
	var delivered ControlSnapshot
	s := &LocalSession{
		State: SessionState{Admission: ad, SID: "PA_guest", Active: true},
		epoch: "room-epoch",
		apply: func(p MediaPermissions) bool {
			if !ready {
				return false
			}
			applied = p
			return true
		},
		send: func(v ControlSnapshot) { delivered = v },
	}
	b.sessions["meeting"] = map[string]*LocalSession{"guest": s}
	state := SessionState{Admission: ad, SID: "PA_guest", Active: true, Permissions: MediaPermissions{Screen: true}}
	v := controlEnvelope{Version: 1, Meeting: "meeting", Epoch: "room-epoch", Revision: 3, Sessions: []SessionState{state}}
	b.project("meeting", v)
	if s.State.Confirmed || applied != (MediaPermissions{}) {
		t.Fatal("failed transport application was acknowledged")
	}
	ready = true
	b.project("meeting", v)
	if !s.State.Confirmed || applied != state.Permissions {
		t.Fatal("same authoritative revision did not retry failed application")
	}
	old := v
	old.Revision = 2
	old.Sessions = []SessionState{{Admission: ad, SID: "PA_guest", Active: true}}
	b.project("meeting", old)
	if applied != state.Permissions {
		t.Fatal("stale revision revoked current transport permissions")
	}
	wrongSID := v
	wrongSID.Revision++
	wrongSID.Sessions = []SessionState{{Admission: ad, SID: "PA_replacement", Active: true, Permissions: MediaPermissions{Microphone: true}}}
	b.project("meeting", wrongSID)
	if applied != (MediaPermissions{}) || delivered.Error != "stale_session" {
		t.Fatalf("authoritative replacement did not revoke stale transport: permissions=%+v snapshot=%+v", applied, delivered)
	}
	// The replacement's rights must not transfer to the superseded transport,
	// and a delayed snapshot for its former SID must not restore its rights.
	b.project("meeting", v)
	if applied != (MediaPermissions{}) {
		t.Fatal("delayed projection restored superseded transport permissions")
	}
}

func TestBusRemoteLivenessExpiryDoesNotExpirePublicationPermissions(t *testing.T) {
	origin := &Bus{node: "origin-1", rooms: make(map[string]*roomBinding), sessions: make(map[string]map[string]*LocalSession)}
	a := origin.BindRoom("meeting")
	t.Cleanup(a.Close)
	guest := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{Microphone: true, Camera: true})
	authorityJoin(t, a, guest, "PA_guest")
	origin.rooms["meeting"].remote["edge-1"] = time.Now().Add(-time.Hour)
	origin.reconcile()
	if origin.HasRemote("meeting") {
		t.Fatal("expired node liveness kept Origin room alive")
	}
	var applied MediaPermissions
	edge := &Bus{sessions: make(map[string]map[string]*LocalSession)}
	local := &LocalSession{
		State: SessionState{Admission: guest, SID: "PA_guest", Active: true},
		epoch: a.Epoch,
		apply: func(p MediaPermissions) bool { applied = p; return true },
	}
	edge.sessions["meeting"] = map[string]*LocalSession{"guest": local}
	epoch, revision, states := a.view()
	edge.project("meeting", controlEnvelope{Version: 1, Meeting: "meeting", Epoch: epoch, Revision: revision, Sessions: states})
	if applied != guest.Defaults {
		t.Fatalf("node liveness expiry revoked publication rights: %+v", applied)
	}
	// The same transport can restore presence by reconciliation; it does not
	// need a renewed per-user permission grant.
	a.reconcile("edge-1", []SessionState{{Admission: guest, SID: "PA_guest", Active: true, Confirmed: true, Applied: applied}})
	if view := authoritySnapshot(a, "guest", "PA_guest"); view.Participation == nil || view.Participation.Count != 1 {
		t.Fatalf("live transport failed to restore presence: %+v", view)
	}
}

func TestBusNATSOccupancyUsesOnlyLocalHumanRegistrations(t *testing.T) {
	endpoint, _ := startControlNATS(t, "-1")
	guest := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{})
	host := authorityAdmission("host", "origin-1", 1, true, MediaPermissions{})
	api := controlAPI(t, endpoint, guest, host)
	origin := controlBus(t, endpoint, "origin-1")
	edge := controlBus(t, endpoint, "edge-1")
	query := func(node, meeting, want string) {
		t.Helper()
		response, err := api.Request("roomctl."+node+".occupancy", busJSON(t, struct {
			Version int    `json:"version"`
			Meeting string `json:"meeting_id"`
		}{1, meeting}), time.Second)
		if err != nil {
			t.Fatalf("%s occupancy: %v", node, err)
		}
		if string(response.Data) != want {
			t.Fatalf("%s occupancy = %q, want exact ASCII %q", node, response.Data, want)
		}
	}
	query("origin-1", "meeting", "empty")
	query("edge-1", "meeting", "empty")
	authority := origin.BindRoom("meeting")
	edgeAuthority := edge.BindRoom("meeting")
	query("origin-1", "meeting", "empty")
	query("edge-1", "meeting", "empty")

	// Admission counts before ACTIVE, even without any publication permission.
	busAdmit(t, edge, guest, "PA_guest")
	query("edge-1", "meeting", "occupied")
	query("origin-1", "meeting", "empty")
	edge.CancelAdmission("meeting", "guest", "PA_other")
	query("edge-1", "meeting", "occupied")
	edge.CancelAdmission("meeting", "guest", "PA_guest")
	query("edge-1", "meeting", "empty")

	busAdmit(t, edge, guest, "PA_attached")
	session := edge.Attach("meeting", "guest", "PA_attached", func(MediaPermissions) bool { return true }, nil)
	if session == nil {
		t.Fatal("trackless guest did not attach")
	}
	edge.reconcile()
	query("edge-1", "meeting", "occupied")
	// The Origin roster now sees the Edge human, but its local room is empty.
	if view := authoritySnapshot(authority, "guest", "PA_attached"); view.Participation == nil || view.Participation.Count != 1 {
		t.Fatal("test did not establish remote projected presence")
	}
	query("origin-1", "meeting", "empty")
	query("edge-1", "another-meeting", "empty")
	session.Close()
	query("edge-1", "meeting", "empty")

	busAdmit(t, origin, host, "PA_host")
	query("origin-1", "meeting", "occupied")
	query("edge-1", "meeting", "empty")
	busAdmit(t, edge, guest, "PA_removed")
	query("edge-1", "meeting", "occupied")
	edge.UnbindRoom("meeting", edgeAuthority)
	query("edge-1", "meeting", "empty")
	origin.UnbindRoom("meeting", authority)
	query("origin-1", "meeting", "empty")
}

func TestBusNATSOccupancyRejectsInvalidRequestsAndForeignInbox(t *testing.T) {
	endpoint, _ := startControlNATS(t, "-1")
	api := controlAPI(t, endpoint)
	origin := controlBus(t, endpoint, "origin-1")
	valid := `{"version":1,"meeting_id":"meeting"}`
	invalid := []struct{ name, data string }{
		{"empty", ""},
		{"not JSON", "occupied"},
		{"array", `[1,"meeting"]`},
		{"null", `null`},
		{"missing version", `{"meeting_id":"meeting"}`},
		{"missing meeting", `{"version":1}`},
		{"wrong version", `{"version":2,"meeting_id":"meeting"}`},
		{"string version", `{"version":"1","meeting_id":"meeting"}`},
		{"null version", `{"version":null,"meeting_id":"meeting"}`},
		{"null meeting", `{"version":1,"meeting_id":null}`},
		{"number meeting", `{"version":1,"meeting_id":12}`},
		{"empty meeting", `{"version":1,"meeting_id":""}`},
		{"service identity", `{"version":1,"meeting_id":"bridge:meeting"}`},
		{"subject wildcard", `{"version":1,"meeting_id":"meeting.*"}`},
		{"overlong meeting", `{"version":1,"meeting_id":"` + strings.Repeat("x", 129) + `"}`},
		{"extra identity", `{"version":1,"meeting_id":"meeting","user_id":"guest"}`},
		{"lifecycle", `{"version":1,"meeting_id":"meeting","state":"ended"}`},
		{"duplicate version", `{"version":1,"version":1,"meeting_id":"meeting"}`},
		{"duplicate meeting", `{"version":1,"meeting_id":"meeting","meeting_id":"other"}`},
		{"escaped duplicate", `{"version":1,"meeting_id":"meeting","meeting\u005fid":"other"}`},
		{"trailing object", valid + `{}`},
		{"trailing junk", valid + `x`},
		{"unclosed object", `{"version":1,"meeting_id":"meeting"`},
		{"invalid UTF-8", valid + string([]byte{0xff})},
		{"over 512 bytes", valid + strings.Repeat(" ", 513-len(valid))},
	}
	for _, request := range invalid {
		t.Run(request.name, func(t *testing.T) {
			response, err := api.Request("roomctl.origin-1.occupancy", []byte(request.data), 50*time.Millisecond)
			if !errors.Is(err, nats.ErrTimeout) {
				t.Fatalf("invalid request answered: %v, %v", response, err)
			}
		})
	}
	// The limit is inclusive and object key ordering is irrelevant.
	boundary := `{"meeting_id":"meeting","version":1}`
	boundary += strings.Repeat(" ", 512-len(boundary))
	response, err := api.Request("roomctl.origin-1.occupancy", []byte(boundary), time.Second)
	if err != nil || string(response.Data) != "empty" {
		t.Fatalf("valid 512-byte request: %v, %v", response, err)
	}

	foreign := "_INBOX.permissions.origin-1.occupancy"
	sub, err := origin.nc.SubscribeSync(foreign)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	if err := origin.nc.FlushTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
	if err := api.PublishRequest("roomctl.origin-1.occupancy", foreign, []byte(valid)); err != nil {
		t.Fatal(err)
	}
	if response, err := sub.NextMsg(50 * time.Millisecond); !errors.Is(err, nats.ErrTimeout) {
		t.Fatalf("foreign inbox received occupancy: %v, %v", response, err)
	}

	// Model the closing window while the subscription is still registered.
	func() {
		origin.mu.Lock()
		origin.closed = true
		origin.mu.Unlock()
		defer func() {
			origin.mu.Lock()
			origin.closed = false
			origin.mu.Unlock()
		}()
		if response, err := api.Request("roomctl.origin-1.occupancy", []byte(valid), 50*time.Millisecond); !errors.Is(err, nats.ErrTimeout) {
			t.Fatalf("closing bus answered occupancy: %v, %v", response, err)
		}
	}()
}

func TestBusLocallyOccupiedIgnoresClosedAndUnregisteredSessions(t *testing.T) {
	open := &LocalSession{}
	closed := &LocalSession{closed: true}
	b := &Bus{sessions: map[string]map[string]*LocalSession{
		"closed": {"guest": closed},
		"mixed":  {"closed": closed, "open": open},
	}}
	if b.locallyOccupied("missing") || b.locallyOccupied("closed") {
		t.Fatal("absent or closed local registrations counted as humans")
	}
	if !b.locallyOccupied("mixed") {
		t.Fatal("open admission without tracks was omitted")
	}
	open.mu.Lock()
	open.closed = true
	open.mu.Unlock()
	if b.locallyOccupied("mixed") {
		t.Fatal("closing the final registration left occupancy")
	}
}

func TestBusTerminalProjectionRevokesEveryRoleAndCannotRestorePublication(t *testing.T) {
	for _, host := range []bool{false, true} {
		t.Run(fmt.Sprintf("host=%t", host), func(t *testing.T) {
			full := MediaPermissions{true, true, true}
			state := SessionState{
				Admission: authorityAdmission("human", "edge-1", 1, host, full),
				SID:       "PA_human", Permissions: full, Applied: full, Confirmed: true, Active: true,
			}
			applied := full
			session := &LocalSession{State: state, epoch: "epoch1", revision: 1, apply: func(p MediaPermissions) bool {
				applied = p
				return true
			}}
			b := &Bus{sessions: map[string]map[string]*LocalSession{"meeting": {"human": session}}}
			terminal := controlEnvelope{Version: 1, Meeting: "meeting", Epoch: "epoch1", Revision: 2, Sessions: []SessionState{state}, Ended: true}
			b.project("meeting", terminal)
			if applied != (MediaPermissions{}) || session.State.Permissions != (MediaPermissions{}) || session.closed || !session.ended {
				t.Fatalf("terminal projection did not revoke publication while retaining transport: %+v, applied %+v", session.State, applied)
			}
			// A delayed projection can have a greater revision but cannot undo end.
			terminal.Ended = false
			terminal.Revision++
			b.project("meeting", terminal)
			if applied != (MediaPermissions{}) || session.State.Permissions != (MediaPermissions{}) || session.closed || !session.ended {
				t.Fatal("late projection restored publication or disconnected transport")
			}
		})
	}
}

func TestBusNATSEndRevokesGuestWithoutRemovingTransport(t *testing.T) {
	endpoint, _ := startControlNATS(t, "-1")
	guest := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{Microphone: true, Camera: true, Screen: true})
	host := authorityAdmission("host", "edge-1", 1, true, MediaPermissions{})
	api := controlAPI(t, endpoint, guest, host)
	origin := controlBus(t, endpoint, "origin-1")
	edge := controlBus(t, endpoint, "edge-1")
	authority := origin.BindRoom("meeting")
	edge.BindRoom("meeting")
	busAdmit(t, edge, guest, "PA_guest")
	replies := make(chan ControlSnapshot, 256)
	s := edge.Attach("meeting", "guest", "PA_guest", func(MediaPermissions) bool { return true }, func(v ControlSnapshot) { replies <- v })
	if s == nil {
		t.Fatal("guest did not attach")
	}
	busAdmit(t, edge, host, "PA_host")
	hostReplies := make(chan ControlSnapshot, 256)
	h := edge.Attach("meeting", "host", "PA_host", func(MediaPermissions) bool { return true }, func(v ControlSnapshot) { hostReplies <- v })
	if h == nil {
		t.Fatal("host did not attach")
	}
	edge.reconcile()
	epoch, revision, states := authority.view()
	late := controlEnvelope{Version: 1, Meeting: "meeting", Epoch: epoch, Revision: revision + 100, Sessions: states}
	response, err := api.Request("roomctl.origin-1.lifecycle", []byte(`{"version":1,"meeting_id":"meeting","state":"ended"}`), time.Second)
	if err != nil || string(response.Data) != "ok" {
		t.Fatalf("end lifecycle response: %v %v", response, err)
	}
	edge.reconcile()
	// A later-arriving pre-end projection must never restore either role.
	edge.project("meeting", late)
	edge.reconcile()
	for _, participant := range []struct {
		session *LocalSession
		replies <-chan ControlSnapshot
	}{{s, replies}, {h, hostReplies}} {
		if got := busPermissions(participant.session); got != (MediaPermissions{}) {
			t.Fatalf("ended room left %s publishing: %+v", participant.session.State.Admission.User, got)
		}
		busControl(t, participant.session, ControlRequest{Version: 1, ID: "after-end", Action: "sync"})
		if reply := awaitControlReply(t, participant.replies, "after-end"); reply.Error != "meeting_ended" {
			t.Fatalf("ended transport control response: %+v", reply)
		}
		participant.session.mu.Lock()
		closed := participant.session.closed
		participant.session.mu.Unlock()
		if closed {
			t.Fatal("meeting end disconnected existing listening transport")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := edge.Admit(ctx, "meeting", "guest", guest.Join, "PA_new"); err == nil {
		t.Fatal("ended room accepted a new transport")
	}
}

func TestBusOriginRoomResetRebuildsDefaultsWithFreshEpoch(t *testing.T) {
	endpoint, _ := startControlNATS(t, "-1")
	guest := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{Camera: true})
	controlAPI(t, endpoint, guest)
	origin := controlBus(t, endpoint, "origin-1")
	edge := controlBus(t, endpoint, "edge-1")
	old := origin.BindRoom("meeting")
	edge.BindRoom("meeting")
	busAdmit(t, edge, guest, "PA_guest")
	replies := make(chan ControlSnapshot, 256)
	s := edge.Attach("meeting", "guest", "PA_guest", func(MediaPermissions) bool { return true }, func(v ControlSnapshot) { replies <- v })
	if s == nil {
		t.Fatal("guest did not attach")
	}
	edge.reconcile()
	busControl(t, s, ControlRequest{Version: 1, ID: "hand", Action: "set_hand", Raised: controlBool(true)})
	if reply := awaitControlReply(t, replies, "hand"); reply.Error != "" {
		t.Fatalf("initial room control: %+v", reply)
	}
	// Destroy the actual Origin room, not merely its network connection.
	origin.UnbindRoom("meeting", old)
	fresh := origin.BindRoom("meeting")
	edge.reconcile()
	edge.reconcile()
	busControl(t, s, ControlRequest{Version: 1, ID: "rebuilt", Action: "sync"})
	reply := awaitControlReply(t, replies, "rebuilt")
	if reply.Error != "" || reply.Epoch == old.Epoch || reply.Epoch != fresh.Epoch || reply.Participation == nil || reply.Participation.Self.Hand || reply.Participation.Count != 1 {
		t.Fatalf("room reset did not rebuild authoritative presence: %+v", reply)
	}
	if got := busPermissions(s); got != guest.Defaults {
		t.Fatalf("room reset did not restore fresh admission defaults: %+v", got)
	}
	// An API denial must not evict this live transport before authority has
	// accepted a replacement admission.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := edge.Admit(ctx, "meeting", "guest", "uncommitted-join", "PA_other"); err == nil {
		t.Fatal("uncommitted admission replaced current transport")
	}
	busControl(t, s, ControlRequest{Version: 1, ID: "still-current", Action: "set_hand", Raised: controlBool(true)})
	if reply := awaitControlReply(t, replies, "still-current"); reply.Error != "" || reply.Participation == nil || !reply.Participation.Self.Hand {
		t.Fatalf("denied replacement damaged current transport: %+v", reply)
	}
}

func TestBusReconnectRetainsPermissionsRejectsOfflineControlAndRepairsState(t *testing.T) {
	endpoint, stop := startControlNATS(t, "-1")
	guest := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{Microphone: true})
	controlAPI(t, endpoint, guest)
	origin := controlBus(t, endpoint, "origin-1")
	edge := controlBus(t, endpoint, "edge-1")
	a := origin.BindRoom("meeting")
	edge.BindRoom("meeting")
	busAdmit(t, edge, guest, "PA_guest")
	replies := make(chan ControlSnapshot, 256)
	s := edge.Attach("meeting", "guest", "PA_guest", func(MediaPermissions) bool { return true }, func(v ControlSnapshot) { replies <- v })
	if s == nil {
		t.Fatal("guest did not attach")
	}
	edge.reconcile()
	edgeDisconnected, originDisconnected := make(chan struct{}, 1), make(chan struct{}, 1)
	edgeReconnected, originReconnected := make(chan struct{}, 1), make(chan struct{}, 1)
	edge.nc.SetDisconnectErrHandler(func(*nats.Conn, error) { edgeDisconnected <- struct{}{} })
	origin.nc.SetDisconnectErrHandler(func(*nats.Conn, error) { originDisconnected <- struct{}{} })
	edge.nc.SetReconnectHandler(func(*nats.Conn) { edgeReconnected <- struct{}{} })
	origin.nc.SetReconnectHandler(func(*nats.Conn) { originReconnected <- struct{}{} })
	stop()
	awaitBus(t, edgeDisconnected)
	awaitBus(t, originDisconnected)
	if err := edge.nc.Publish("roomctl.origin-1.from.edge-1", []byte(`{}`)); !errors.Is(err, nats.ErrReconnectBufExceeded) {
		t.Fatalf("disconnected control publication was buffered: %v", err)
	}
	busControl(t, s, ControlRequest{Version: 1, ID: "offline", Action: "set_hand", Raised: controlBool(true)})
	if reply := awaitControlReply(t, replies, "offline"); reply.Error != "authority_unavailable" || reply.Participation == nil || reply.Participation.Self.Hand {
		t.Fatalf("offline control changed state or lost snapshot: %+v", reply)
	}
	if got := busPermissions(s); got != guest.Defaults {
		t.Fatalf("partition expired existing publication rights: %+v", got)
	}
	// A missed Origin state change must be repaired after the broker returns;
	// the disconnected request above must never replay as a raised hand.
	a.End()
	u, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	startControlNATS(t, u.Port())
	awaitBus(t, edgeReconnected)
	awaitBus(t, originReconnected)
	edge.reconcile()
	if got := busPermissions(s); got != (MediaPermissions{}) {
		t.Fatalf("reconnected edge did not repair missed end: %+v", got)
	}
	busControl(t, s, ControlRequest{Version: 1, ID: "reconnected", Action: "sync"})
	if reply := awaitControlReply(t, replies, "reconnected"); reply.Error != "meeting_ended" || reply.Participation == nil || reply.Participation.Self.Hand {
		t.Fatalf("reconnect replayed offline control or lost terminal state: %+v", reply)
	}
}
