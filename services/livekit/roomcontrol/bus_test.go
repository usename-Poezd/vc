package roomcontrol

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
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

// Real Core permissions deliberately have no inter-SFU publish/subscribe rule.
func startControlNATS(t *testing.T, port string) (string, func()) {
	t.Helper()
	binary, err := exec.LookPath("nats-server")
	if err != nil {
		t.Skip("NATS integration requires nats-server on PATH")
	}
	var users []string
	for _, node := range []string{"origin-1", "edge-1", "edge-2"} {
		users = append(users, fmt.Sprintf(`{user: "audio-%[1]s", password: "secret", permissions: {
      publish: {allow: ["roomctl.api.admit.%[1]s"]}
      subscribe: {allow: ["roomctl.%[1]s.lifecycle", "roomctl.%[1]s.occupancy", "_INBOX.permissions.%[1]s.>"]}
      allow_responses: {max: 1, expires: "5s"}
    }}`, node))
	}
	users = append(users, `{user: "api", password: "secret", permissions: {
      publish: {allow: ["roomctl.origin-1.lifecycle", "roomctl.edge-1.lifecycle", "roomctl.edge-2.lifecycle", "roomctl.origin-1.occupancy", "roomctl.edge-1.occupancy", "roomctl.edge-2.occupancy", "_INBOX.permissions.origin-1.>", "_INBOX.permissions.edge-1.>", "_INBOX.permissions.edge-2.>"]}
      subscribe: {allow: ["roomctl.api.admit.origin-1", "roomctl.api.admit.edge-1", "roomctl.api.admit.edge-2", "_INBOX.api.>"]}
    }}`)
	config := fmt.Sprintf("listen: \"127.0.0.1:%s\"\nauthorization { users: [%s] }\n", port, strings.Join(users, ",\n"))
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
	for _, node := range []string{"origin-1", "edge-1", "edge-2"} {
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

func busAdmit(t *testing.T, r *Room, ad Admission, sid, bridgeSession string) *LocalSession {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	s, err := r.Admit(ctx, ad.User, ad.Join, sid, bridgeSession)
	if err != nil {
		t.Fatalf("admit %s/%s: %v", ad.User, sid, err)
	}
	if s == nil || !s.Live() {
		t.Fatal("admission returned no live registration")
	}
	t.Cleanup(s.Close)
	return s
}

func busControl(t *testing.T, s *LocalSession, request ControlRequest) {
	t.Helper()
	s.SubmitControl(busJSON(t, request))
}

type controlObserver struct {
	session      *LocalSession
	events       chan ControlEvent
	applied      chan MediaPermissions
	disconnected chan struct{}
	mu           sync.Mutex
	permissions  MediaPermissions
}

func observeControl(t *testing.T, s *LocalSession) *controlObserver {
	t.Helper()
	o := &controlObserver{
		session:      s,
		events:       make(chan ControlEvent, 2048),
		applied:      make(chan MediaPermissions, 2048),
		disconnected: make(chan struct{}),
	}
	var once sync.Once
	if !s.Attach(func(p MediaPermissions) bool {
		o.mu.Lock()
		o.permissions = p
		o.mu.Unlock()
		o.applied <- p
		return true
	}, func(event ControlEvent) error {
		if event.Event == "snapshot" {
			s.room.mu.Lock()
			ready := s.active && s.writable && s.joined
			s.room.mu.Unlock()
			if !ready {
				return errors.New("snapshot delivered before ACTIVE, Writable and authoritative joined")
			}
		}
		o.events <- event
		return nil
	}, func() { once.Do(func() { close(o.disconnected) }) }) {
		t.Fatal("live admission did not attach")
	}
	return o
}

func (o *controlObserver) permissionsNow() MediaPermissions {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.permissions
}

func (o *controlObserver) next(t *testing.T) ControlEvent {
	t.Helper()
	select {
	case event := <-o.events:
		return event
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for control event")
		return ControlEvent{}
	}
}

func (o *controlObserver) event(t *testing.T, name string) ControlEvent {
	t.Helper()
	for {
		event := o.next(t)
		if event.Event == name {
			return event
		}
		if event.Event == "error" || event.Event == "room_ended" {
			t.Fatalf("waiting for %s, received %+v", name, event)
		}
	}
}

func (o *controlObserver) sync(t *testing.T) Participation {
	t.Helper()
	busControl(t, o.session, ControlRequest{Action: "sync"})
	var result Participation
	for {
		event := o.event(t, "snapshot")
		if event.Participation == nil {
			t.Fatal("snapshot has no participation")
		}
		p := event.Participation
		if result.Self.User == "" {
			result.Host, result.Self = p.Host, p.Self
			result.DisplayNames = make(map[string]string)
			if p.Participants != nil {
				participants := []ControlParticipant{}
				result.Participants = &participants
			}
		} else if result.Host != p.Host || result.Self != p.Self {
			t.Fatal("snapshot parts changed recipient")
		}
		result.Count += p.Count
		result.Roster = append(result.Roster, p.Roster...)
		result.Hands = append(result.Hands, p.Hands...)
		for user, name := range p.DisplayNames {
			result.DisplayNames[user] = name
		}
		if p.Participants != nil {
			*result.Participants = append(*result.Participants, *p.Participants...)
		}
		if !event.More {
			return result
		}
	}
}

func (o *controlObserver) activate(t *testing.T) Participation {
	t.Helper()
	o.session.Activate()
	o.session.Writable()
	return o.sync(t)
}

func (o *controlObserver) waitPermissions(t *testing.T, want MediaPermissions) {
	t.Helper()
	for {
		select {
		case got := <-o.applied:
			if got == want {
				return
			}
		case <-time.After(4 * time.Second):
			t.Fatalf("permissions = %+v, want %+v", o.permissionsNow(), want)
		}
	}
}

type controlNetwork struct {
	origin, edge1, edge2          *Room
	originBus, edgeBus1, edgeBus2 *Bus
	pair1, pair2                  *controlLinkPair
	api                           *nats.Conn
	stopNATS                      func()
}

func newControlNetwork(t *testing.T, admissions ...Admission) *controlNetwork {
	t.Helper()
	endpoint, stop := startControlNATS(t, "-1")
	n := &controlNetwork{api: controlAPI(t, endpoint, admissions...), stopNATS: stop}
	n.originBus = controlBus(t, endpoint, "origin-1")
	n.edgeBus1 = controlBus(t, endpoint, "edge-1")
	n.edgeBus2 = controlBus(t, endpoint, "edge-2")
	n.origin = n.originBus.BindRoom("meeting")
	n.edge1 = n.edgeBus1.BindRoom("meeting")
	n.edge2 = n.edgeBus2.BindRoom("meeting")
	n.pair1 = newControlLinkPair(t, n.origin, n.edge1, "edge-1", testCommandA, testInstanceA)
	n.pair2 = newControlLinkPair(t, n.origin, n.edge2, "edge-2", testCommandB, testInstanceB)
	n.pair1.bootstrap(t)
	n.pair2.bootstrap(t)
	n.pair1.run(t)
	n.pair2.run(t)
	return n
}

func occupancyQuery(t *testing.T, api *nats.Conn, node, meeting, want string) {
	t.Helper()
	response, err := api.Request("roomctl."+node+".occupancy", busJSON(t, struct {
		Version int    `json:"version"`
		Meeting string `json:"meeting_id"`
	}{1, meeting}), time.Second)
	if err != nil || string(response.Data) != want {
		t.Fatalf("%s occupancy = %v, %v; want %q", node, response, err, want)
	}
}

func TestBusNATSOccupancyUsesOnlyLocalHumanRegistrations(t *testing.T) {
	guest := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{})
	host := authorityAdmission("host", "origin-1", 1, true, MediaPermissions{})
	n := newControlNetwork(t, guest, host)
	for _, node := range []string{"origin-1", "edge-1", "edge-2"} {
		occupancyQuery(t, n.api, node, "meeting", "empty")
	}
	s := busAdmit(t, n.edge1, guest, "PA_guest", n.pair1.session())
	occupancyQuery(t, n.api, "edge-1", "meeting", "occupied")
	occupancyQuery(t, n.api, "origin-1", "meeting", "empty")
	occupancyQuery(t, n.api, "edge-2", "meeting", "empty")
	observer := observeControl(t, s)
	if p := observer.activate(t); p.Count != 1 || !reflect.DeepEqual(p.Roster, []string{"guest"}) {
		t.Fatalf("trackless guest missing from roster: %+v", p)
	}
	occupancyQuery(t, n.api, "origin-1", "meeting", "empty")
	occupancyQuery(t, n.api, "edge-1", "other-meeting", "empty")
	s.Close()
	occupancyQuery(t, n.api, "edge-1", "meeting", "empty")
	h := busAdmit(t, n.origin, host, "PA_host", "")
	occupancyQuery(t, n.api, "origin-1", "meeting", "occupied")
	h.Close()
	occupancyQuery(t, n.api, "origin-1", "meeting", "empty")
	pending := busAdmit(t, n.edge1, guest, "PA_pending", n.pair1.session())
	n.edgeBus1.UnbindRoom(n.edge1)
	if pending.Live() {
		t.Fatal("room destruction retained pre-ACTIVE registration")
	}
	occupancyQuery(t, n.api, "edge-1", "meeting", "empty")
}

func TestBusNATSOccupancyRejectsInvalidRequestsAndForeignInbox(t *testing.T) {
	endpoint, _ := startControlNATS(t, "-1")
	api := controlAPI(t, endpoint)
	origin := controlBus(t, endpoint, "origin-1")
	valid := `{"version":1,"meeting_id":"meeting"}`
	invalid := []struct{ name, data string }{
		{"empty", ""}, {"not JSON", "occupied"}, {"array", `[1,"meeting"]`}, {"null", `null`},
		{"missing version", `{"meeting_id":"meeting"}`}, {"missing meeting", `{"version":1}`},
		{"wrong version", `{"version":2,"meeting_id":"meeting"}`}, {"string version", `{"version":"1","meeting_id":"meeting"}`},
		{"null version", `{"version":null,"meeting_id":"meeting"}`}, {"null meeting", `{"version":1,"meeting_id":null}`},
		{"number meeting", `{"version":1,"meeting_id":12}`}, {"empty meeting", `{"version":1,"meeting_id":""}`},
		{"service identity", `{"version":1,"meeting_id":"bridge:meeting"}`}, {"subject wildcard", `{"version":1,"meeting_id":"meeting.*"}`},
		{"overlong meeting", `{"version":1,"meeting_id":"` + strings.Repeat("x", 129) + `"}`},
		{"extra identity", `{"version":1,"meeting_id":"meeting","user_id":"guest"}`},
		{"lifecycle", `{"version":1,"meeting_id":"meeting","state":"ended"}`},
		{"duplicate version", `{"version":1,"version":1,"meeting_id":"meeting"}`},
		{"duplicate meeting", `{"version":1,"meeting_id":"meeting","meeting_id":"other"}`},
		{"escaped duplicate", `{"version":1,"meeting_id":"meeting","meeting\u005fid":"other"}`},
		{"trailing object", valid + `{}`}, {"trailing junk", valid + `x`},
		{"unclosed object", `{"version":1,"meeting_id":"meeting"`}, {"invalid UTF-8", valid + string([]byte{0xff})},
		{"over 512 bytes", valid + strings.Repeat(" ", 513-len(valid))},
	}
	for _, request := range invalid {
		t.Run(request.name, func(t *testing.T) {
			response, err := api.Request("roomctl.origin-1.occupancy", []byte(request.data), 30*time.Millisecond)
			if !errors.Is(err, nats.ErrTimeout) {
				t.Fatalf("invalid request answered: %v, %v", response, err)
			}
		})
	}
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
	if response, err := sub.NextMsg(30 * time.Millisecond); !errors.Is(err, nats.ErrTimeout) {
		t.Fatalf("foreign inbox received occupancy: %v, %v", response, err)
	}
}

func TestBusNATSLifecycleWaitsForLocalRevocationAndRetainsListeners(t *testing.T) {
	full := MediaPermissions{Microphone: true, Camera: true, Screen: true}
	host := authorityAdmission("host", "origin-1", 1, true, MediaPermissions{})
	guest := authorityAdmission("guest", "edge-1", 1, false, full)
	remoteHost := authorityAdmission("remote-host", "edge-2", 1, true, MediaPermissions{})
	n := newControlNetwork(t, host, guest, remoteHost)
	h := observeControl(t, busAdmit(t, n.origin, host, "PA_host", ""))
	g := observeControl(t, busAdmit(t, n.edge1, guest, "PA_guest", n.pair1.session()))
	rh := observeControl(t, busAdmit(t, n.edge2, remoteHost, "PA_remote", n.pair2.session()))
	for _, o := range []*controlObserver{h, g, rh} {
		o.activate(t)
		o.waitPermissions(t, full)
	}
	for repeat := range 2 {
		response, err := n.api.Request("roomctl.origin-1.lifecycle", []byte(`{"version":1,"meeting_id":"meeting","state":"ended"}`), time.Second)
		if err != nil || string(response.Data) != "ok" {
			t.Fatalf("end lifecycle: %v, %v", response, err)
		}
		if h.permissionsNow() != (MediaPermissions{}) {
			t.Fatal("lifecycle replied before local publication revocation")
		}
		if repeat == 0 {
			for _, o := range []*controlObserver{h, g, rh} {
				o.event(t, "room_ended")
				if o.permissionsNow() != (MediaPermissions{}) {
					t.Fatal("end failed to revoke publication grants")
				}
				select {
				case <-o.disconnected:
					t.Fatal("end disconnected a listening transport")
				default:
				}
			}
		}
	}
	for _, o := range []*controlObserver{h, g, rh} {
		busControl(t, o.session, ControlRequest{Action: "sync"})
		o.event(t, "room_ended")
		if o.permissionsNow() != (MediaPermissions{}) {
			t.Fatal("late sync restored publication")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := n.edge1.Admit(ctx, guest.User, guest.Join, "PA_late", n.pair1.session()); err == nil {
		t.Fatal("terminal room accepted new admission")
	}
	response, err := n.api.Request("roomctl.origin-1.lifecycle", []byte(`{"version":1,"meeting_id":"absent","state":"ended"}`), time.Second)
	if err != nil || string(response.Data) != "ok" {
		t.Fatalf("ending absent room: %v, %v", response, err)
	}
}

func TestBusNATSLifecycleRejectsForeignInbox(t *testing.T) {
	host := authorityAdmission("host", "origin-1", 1, true, MediaPermissions{})
	n := newControlNetwork(t, host)
	h := observeControl(t, busAdmit(t, n.origin, host, "PA_host", ""))
	h.activate(t)
	foreign := "_INBOX.permissions.origin-1.lifecycle"
	sub, err := n.originBus.nc.SubscribeSync(foreign)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	if err := n.originBus.nc.FlushTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
	if err := n.api.PublishRequest("roomctl.origin-1.lifecycle", foreign, []byte(`{"version":1,"meeting_id":"meeting","state":"ended"}`)); err != nil {
		t.Fatal(err)
	}
	if response, err := sub.NextMsg(30 * time.Millisecond); !errors.Is(err, nats.ErrTimeout) {
		t.Fatalf("foreign lifecycle inbox answered: %v, %v", response, err)
	}
	if p := h.sync(t); !p.Host || h.permissionsNow() != (MediaPermissions{true, true, true}) {
		t.Fatal("foreign lifecycle ended the room")
	}
}

func TestBusNATSOutageDoesNotInterruptOrderedControlOnLiveLinks(t *testing.T) {
	host := authorityAdmission("host", "origin-1", 1, true, MediaPermissions{})
	first := authorityAdmission("first", "edge-1", 1, false, MediaPermissions{})
	second := authorityAdmission("second", "edge-2", 1, false, MediaPermissions{})
	n := newControlNetwork(t, host, first, second)
	h := observeControl(t, busAdmit(t, n.origin, host, "PA_host", ""))
	a := observeControl(t, busAdmit(t, n.edge1, first, "PA_first", n.pair1.session()))
	b := observeControl(t, busAdmit(t, n.edge2, second, "PA_second", n.pair2.session()))
	for _, o := range []*controlObserver{h, a, b} {
		o.activate(t)
	}
	// Close each NATS connection as well as Core: no reconnect timing enters the assertion.
	n.stopNATS()
	n.originBus.nc.Close()
	n.edgeBus1.nc.Close()
	n.edgeBus2.nc.Close()
	for _, raised := range []bool{true, true, false} {
		busControl(t, a.session, ControlRequest{Action: "set_hand", Raised: new(raised)})
	}
	for _, o := range []*controlObserver{h, a, b} {
		for _, want := range []bool{true, false} {
			event := o.event(t, "hand_changed")
			if event.User != first.User || event.Raised == nil || *event.Raised != want {
				t.Fatalf("unordered or duplicate hand transition: %+v, want %t", event, want)
			}
		}
	}
	// Snapshot is an ordered local barrier, not a second RPC on the dead broker.
	for _, o := range []*controlObserver{h, a, b} {
		if p := o.sync(t); p.Count != 3 || len(p.Hands) != 0 {
			t.Fatalf("control did not survive Core outage: %+v", p)
		}
	}
	busControl(t, h.session, ControlRequest{Action: "set_permission", User: first.User, SID: "PA_first", Source: "microphone", Allowed: new(true)})
	a.waitPermissions(t, MediaPermissions{Microphone: true})
	if event := h.event(t, "permissions_changed"); event.Participant == nil || !event.Participant.Permissions.Microphone {
		t.Fatalf("permission decision did not cross live Link: %+v", event)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := n.edge1.Admit(ctx, first.User, first.Join, "PA_new", n.pair1.session()); err == nil {
		t.Fatal("fresh admission succeeded without API")
	}
	if !a.session.Live() || a.permissionsNow() != (MediaPermissions{Microphone: true}) {
		t.Fatal("failed fresh admission retired existing transport")
	}
}

func TestBusNATSAdmissionChecksBridgePairAndResumeBeforeReplacement(t *testing.T) {
	guest := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{Camera: true})
	n := newControlNetwork(t, guest)
	s := busAdmit(t, n.edge1, guest, "PA_guest", n.pair1.session())
	g := observeControl(t, s)
	g.activate(t)
	for _, claim := range []string{"", testCommandA + ":" + testInstanceB, testCommandB + ":" + testInstanceA} {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err := n.edge1.Admit(ctx, guest.User, guest.Join, "PA_invalid", claim)
		cancel()
		if err == nil || !s.Live() {
			t.Fatalf("pair claim %q accepted or retired live transport: %v", claim, err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	resumed, err := n.edge1.Admit(ctx, guest.User, guest.Join, "PA_guest", n.pair1.session())
	if err != nil || resumed != s {
		t.Fatalf("resume created another registration: %p != %p, %v", resumed, s, err)
	}
	if _, err := n.edge1.Admit(ctx, guest.User, "join-revoked", "PA_guest", n.pair1.session()); err == nil || !s.Live() {
		t.Fatal("failed API validation cancelled live resume")
	}
	replacement := busAdmit(t, n.edge1, guest, "PA_replacement", n.pair1.session())
	awaitBus(t, g.disconnected)
	if s.Live() || !replacement.Live() {
		t.Fatal("accepted replacement did not retire exact old registration")
	}
	s.Close()
	if !replacement.Live() {
		t.Fatal("late Close of old SID cancelled replacement")
	}
	if _, err := n.edge1.Admit(ctx, guest.User, guest.Join, "PA_guest", n.pair1.session()); err == nil || !replacement.Live() {
		t.Fatal("retired SID replaced current admission")
	}
}

func TestBusNATSLifecycleAcknowledgesOnlyAfterPublicationRevocation(t *testing.T) {
	ad := authorityAdmission("host", "origin-1", 1, true, MediaPermissions{})
	n := newControlNetwork(t, ad)
	s := busAdmit(t, n.origin, ad, "PA_host", "")
	revoking := make(chan struct{})
	release := make(chan struct{})
	events := make(chan ControlEvent, 16)
	armed := make(chan struct{})
	var revokeOnce, releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	if !s.Attach(func(p MediaPermissions) bool {
		select {
		case <-armed:
			if p == (MediaPermissions{}) {
				revokeOnce.Do(func() { close(revoking) })
				<-release
			}
		default:
		}
		return true
	}, func(event ControlEvent) error { events <- event; return nil }, func() {}) {
		t.Fatal("admission did not attach")
	}
	s.Activate()
	s.Writable()
	busControl(t, s, ControlRequest{Action: "sync"})
	select {
	case event := <-events:
		if event.Event != "snapshot" {
			t.Fatalf("initial event = %+v", event)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("initial sync did not finish")
	}
	close(armed)
	type reply struct {
		message *nats.Msg
		err     error
	}
	result := make(chan reply, 1)
	go func() {
		message, err := n.api.Request("roomctl.origin-1.lifecycle", []byte(`{"version":1,"meeting_id":"meeting","state":"ended"}`), 3*time.Second)
		result <- reply{message, err}
	}()
	awaitBus(t, revoking)
	select {
	case got := <-result:
		t.Fatalf("lifecycle replied while publication revocation was blocked: %+v", got)
	default:
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case got := <-result:
		if got.err != nil || string(got.message.Data) != "ok" {
			t.Fatalf("lifecycle response = %+v", got)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("lifecycle did not finish after publication revocation")
	}
}

func TestBusNATSAdmissionRejectsInvalidAPIWithoutReplacingLiveTransport(t *testing.T) {
	ad := authorityAdmission("guest", "origin-1", 1, false, MediaPermissions{Camera: true})
	endpoint, _ := startControlNATS(t, "-1")
	api, err := nats.Connect(endpoint, nats.UserInfo("api", "secret"), nats.CustomInboxPrefix("_INBOX.api"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(api.Close)
	var mu sync.Mutex
	response := busJSON(t, ad)
	_, err = api.Subscribe("roomctl.api.admit.origin-1", func(msg *nats.Msg) {
		mu.Lock()
		data := bytes.Clone(response)
		mu.Unlock()
		if data != nil {
			_ = msg.Respond(data)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := api.FlushTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
	b := controlBus(t, endpoint, "origin-1")
	r := b.BindRoom("meeting")
	s := busAdmit(t, r, ad, "PA_guest", "")
	g := observeControl(t, s)
	g.activate(t)
	invalid := []struct {
		name   string
		mutate func(*Admission)
	}{
		{"version", func(v *Admission) { v.Version = 2 }},
		{"meeting", func(v *Admission) { v.Meeting = "another" }},
		{"user", func(v *Admission) { v.User = "another" }},
		{"join", func(v *Admission) { v.Join = "another" }},
		{"node", func(v *Admission) { v.Node = "edge-1" }},
		{"origin", func(v *Admission) { v.Origin = "origin.*" }},
		{"changed Origin", func(v *Admission) { v.Origin = "origin-2" }},
		{"generation", func(v *Admission) { v.Generation = 0 }},
		{"display name", func(v *Admission) { v.DisplayName = "Имя\nс переносом" }},
	}
	for _, test := range invalid {
		t.Run(test.name, func(t *testing.T) {
			value := ad
			test.mutate(&value)
			mu.Lock()
			response = busJSON(t, value)
			mu.Unlock()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if _, err := r.Admit(ctx, ad.User, ad.Join, "PA_new", ""); err == nil {
				t.Fatal("invalid API admission accepted")
			}
			if !s.Live() || g.permissionsNow() != ad.Defaults {
				t.Fatal("invalid API reply retired or revoked live transport")
			}
		})
	}
	for _, data := range [][]byte{[]byte("denied"), []byte("{"), nil} {
		mu.Lock()
		response = data
		mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		_, err := r.Admit(ctx, ad.User, ad.Join, "PA_new", "")
		cancel()
		if err == nil || !s.Live() {
			t.Fatal("denied, malformed or unavailable API replaced live transport")
		}
	}
	mu.Lock()
	response = busJSON(t, ad)
	mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := r.Admit(ctx, ad.User, ad.Join, "PA_new", testCommandA+":"+testInstanceA); err == nil || !s.Live() {
		t.Fatal("Origin accepted an Edge pair claim")
	}
}

func TestBusNATSConnectReportsUnavailableBrokerAndUnauthorizedNode(t *testing.T) {
	endpoint, stop := startControlNATS(t, "-1")
	if b, err := Connect("unknown-node", endpoint, "secret", ""); err == nil {
		b.Close()
		t.Fatal("unauthorized node connected")
	}
	stop()
	if b, err := Connect("origin-1", endpoint, "secret", ""); err == nil {
		b.Close()
		t.Fatal("Connect succeeded without Core")
	}
}

func TestBusUnbindOldRoomDoesNotRemoveReplacement(t *testing.T) {
	ad := authorityAdmission("host", "origin-1", 1, true, MediaPermissions{})
	endpoint, _ := startControlNATS(t, "-1")
	api := controlAPI(t, endpoint, ad)
	b := controlBus(t, endpoint, "origin-1")
	old := b.BindRoom("meeting")
	oldSession := busAdmit(t, old, ad, "PA_old", "")
	fresh := b.BindRoom("meeting")
	current := busAdmit(t, fresh, ad, "PA_current", "")
	b.UnbindRoom(old)
	if oldSession.Live() || !current.Live() {
		t.Fatal("old room teardown changed replacement registration")
	}
	occupancyQuery(t, api, "origin-1", "meeting", "occupied")
	b.UnbindRoom(fresh)
	if current.Live() {
		t.Fatal("current room teardown retained registration")
	}
	occupancyQuery(t, api, "origin-1", "meeting", "empty")
}
