package roomcontrol

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"
)

func controlJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func awaitControl(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for room control operation")
	}
}

func testClaims(user string, host bool, defaults MediaPermissions) Claims {
	return Claims{User: user, Session: "session-" + user, Root: "origin-1", Host: host, Defaults: defaults}
}

func controlRoom(t *testing.T, node string) *Room {
	t.Helper()
	r := NewRoom(node, "meeting")
	t.Cleanup(r.Close)
	return r
}

func registerControl(t *testing.T, r *Room, claims Claims, sid, bridgeSession string) *LocalSession {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	s, err := r.Register(ctx, claims, sid, bridgeSession)
	if err != nil {
		t.Fatalf("register %s/%s: %v", claims.User, sid, err)
	}
	if s == nil || !s.Live() {
		t.Fatal("registration returned no live transport")
	}
	t.Cleanup(s.Close)
	return s
}

func submitControl(t *testing.T, s *LocalSession, request ControlRequest) {
	t.Helper()
	s.SubmitControl(controlJSON(t, request))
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
	o := &controlObserver{session: s, events: make(chan ControlEvent, 2048), applied: make(chan MediaPermissions, 2048), disconnected: make(chan struct{})}
	var once sync.Once
	if !s.Attach(func(p MediaPermissions) bool {
		o.mu.Lock()
		o.permissions = p
		o.mu.Unlock()
		o.applied <- p
		return true
	}, func(event ControlEvent) error {
		o.events <- event
		return nil
	}, func() { once.Do(func() { close(o.disconnected) }) }) {
		t.Fatal("live registration did not attach")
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
	submitControl(t, o.session, ControlRequest{Action: "sync"})
	var result Participation
	for {
		event := o.event(t, "snapshot")
		if event.Participation == nil {
			t.Fatal("snapshot has no participation")
		}
		data := controlJSON(t, event)
		if len(data) > 64*1024 || len(event.Participation.Roster) > 32 {
			t.Fatalf("unbounded browser snapshot: bytes=%d members=%d", len(data), len(event.Participation.Roster))
		}
		p := event.Participation
		if result.Self.User == "" {
			result.Host, result.Self = p.Host, p.Self
			if p.Roster != nil {
				result.Roster = []string{}
			}
			if p.Hands != nil {
				result.Hands = []Hand{}
			}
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
		if p.DisplayNames != nil {
			if result.DisplayNames == nil {
				result.DisplayNames = make(map[string]string)
			}
			for user, name := range p.DisplayNames {
				result.DisplayNames[user] = name
			}
		}
		if p.Participants != nil {
			if result.Participants == nil {
				t.Fatal("snapshot changed privacy across parts")
			}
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
	origin, edge1, edge2 *Room
	pair1, pair2         *controlLinkPair
}

func newControlNetwork(t *testing.T) *controlNetwork {
	t.Helper()
	n := &controlNetwork{origin: controlRoom(t, "origin-1"), edge1: controlRoom(t, "edge-1"), edge2: controlRoom(t, "edge-2")}
	n.pair1 = newControlLinkPair(t, n.origin, n.edge1, "edge-1", testCommandA, testInstanceA)
	n.pair2 = newControlLinkPair(t, n.origin, n.edge2, "edge-2", testCommandB, testInstanceB)
	n.pair1.bootstrap(t)
	n.pair2.bootstrap(t)
	n.pair1.run(t)
	n.pair2.run(t)
	return n
}

func TestRoomInspectCountsLocalTransportsBeforeActiveAndWithoutTracks(t *testing.T) {
	n := newControlNetwork(t)
	h := observeControl(t, registerControl(t, n.origin, testClaims("host", true, MediaPermissions{}), "PA_host", ""))
	h.activate(t)
	g := observeControl(t, registerControl(t, n.edge1, testClaims("guest", false, MediaPermissions{}), "PA_guest", n.pair1.session()))
	pending := registerControl(t, n.edge1, testClaims("pending", false, MediaPermissions{}), "PA_pending", n.pair1.session())
	before := n.edge1.Inspect()
	if len(before) != 2 {
		t.Fatalf("pre-ACTIVE transport missing: %+v", before)
	}
	for _, transport := range before {
		if transport.State != "connecting" {
			t.Fatalf("pre-ACTIVE transport state: %+v", transport)
		}
	}
	if p := h.sync(t); p.Count != 1 {
		t.Fatal("pre-ACTIVE transport entered roster")
	}
	g.activate(t)
	for _, transport := range n.edge1.Inspect() {
		if transport.User == "guest" && (transport.State != "active" || transport.Session != "session-guest" || transport.SID != "PA_guest") {
			t.Fatalf("active transport coordinates: %+v", transport)
		}
		if transport.User == "pending" && transport.State != "connecting" {
			t.Fatalf("pending transport changed state: %+v", transport)
		}
	}
	for _, r := range []*Room{n.origin, n.edge1} {
		for _, transport := range r.Inspect() {
			if transport.User == "host" && r != n.origin {
				t.Fatal("remote roster counted as local occupancy")
			}
		}
	}
	if got := h.sync(t); got.Count != 2 {
		t.Fatalf("trackless ACTIVE participant missing: %+v", got)
	}
	pending.Close()
	if len(n.edge1.Inspect()) != 1 {
		t.Fatal("pre-ACTIVE abort retained occupancy")
	}
	if len(n.edge2.Inspect()) != 0 {
		t.Fatal("Bridge or mirrored participants counted as local humans")
	}
}

func TestRoomEndWaitsForPublicationRevocationAndRetainsListeners(t *testing.T) {
	r := controlRoom(t, "origin-1")
	h := observeControl(t, registerControl(t, r, testClaims("host", true, MediaPermissions{}), "PA_host", ""))
	h.activate(t)
	g := registerControl(t, r, testClaims("guest", false, MediaPermissions{Camera: true}), "PA_guest", "")
	granted, revoking, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var grantOnce, revokeOnce, releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	if !g.Attach(func(p MediaPermissions) bool {
		if p.Camera {
			grantOnce.Do(func() { close(granted) })
		} else {
			select {
			case <-granted:
				revokeOnce.Do(func() { close(revoking) })
				<-release
			default:
			}
		}
		return true
	}, func(ControlEvent) error { return nil }, func() { t.Error("end disconnected listening transport") }) {
		t.Fatal("attach failed")
	}
	g.Activate()
	awaitControl(t, granted)
	result := make(chan error, 1)
	go func() { result <- r.End(context.Background()) }()
	awaitControl(t, revoking)
	select {
	case err := <-result:
		t.Fatalf("end acknowledged before revocation: %v", err)
	default:
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("end did not finish")
	}
	h.event(t, "room_ended")
	h.waitPermissions(t, MediaPermissions{})
	if len(r.Inspect()) != 2 {
		t.Fatal("end removed listening participants")
	}
	if err := r.End(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Register(context.Background(), testClaims("late", false, MediaPermissions{}), "PA_late", ""); err == nil {
		t.Fatal("ended room accepted late transport")
	}
	submitControl(t, h.session, ControlRequest{Action: "set_hand", Raised: new(true)})
	submitControl(t, h.session, ControlRequest{Action: "sync"})
	h.event(t, "room_ended")
}

func TestRoomInspectRetainsClosingTransportUntilExactRTCShutdownAndRetry(t *testing.T) {
	r := controlRoom(t, "origin-1")
	c := testClaims("guest", false, MediaPermissions{Camera: true})
	s := registerControl(t, r, c, "PA_guest", "")
	granted, stopping, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var grantOnce, stopOnce, releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	if !s.Attach(func(p MediaPermissions) bool {
		if p.Camera {
			grantOnce.Do(func() { close(granted) })
		}
		return true
	}, func(ControlEvent) error { return nil }, func() { stopOnce.Do(func() { close(stopping) }); <-release }) {
		t.Fatal("attach failed")
	}
	s.Activate()
	awaitControl(t, granted)
	ctx, cancel := context.WithCancel(context.Background())
	first := make(chan error, 1)
	go func() { first <- r.CloseTransport(ctx, c.User, c.Session, "PA_guest") }()
	awaitControl(t, stopping)
	if got := r.Inspect(); len(got) != 1 || got[0] != (Transport{User: c.User, Session: c.Session, SID: "PA_guest", State: "closing"}) {
		t.Fatalf("blocked native shutdown lost exact occupancy: %+v", got)
	}
	select {
	case err := <-first:
		t.Fatalf("close acknowledged before RTC stopped: %v", err)
	default:
	}
	cancel()
	select {
	case err := <-first:
		if err != context.Canceled {
			t.Fatalf("cancelled close: %v", err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("close ignored cancellation")
	}
	retry := make(chan error, 1)
	go func() { retry <- r.CloseTransport(context.Background(), c.User, c.Session, "PA_guest") }()
	select {
	case err := <-retry:
		t.Fatalf("retry forgot closing RTC: %v", err)
	default:
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-retry:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("RTC stop did not release close")
	}
	if len(r.Inspect()) != 0 {
		t.Fatal("closed transport retained occupancy")
	}
}

func TestRoomEndClosesAttachedPreActiveAndFencesLateActivation(t *testing.T) {
	for _, node := range []string{"origin-1", "edge-1"} {
		t.Run(node, func(t *testing.T) {
			n := newControlNetwork(t)
			r, pair := n.origin, ""
			if node == "edge-1" {
				r, pair = n.edge1, n.pair1.session()
			}
			s := registerControl(t, r, testClaims("pending", false, MediaPermissions{Camera: true}), "PA_pending", pair)
			stopping, release := make(chan struct{}), make(chan struct{})
			var stopOnce, releaseOnce sync.Once
			t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
			if !s.Attach(func(p MediaPermissions) bool {
				if p != (MediaPermissions{}) {
					t.Error("pre-ACTIVE transport obtained publication")
				}
				return true
			}, func(event ControlEvent) error {
				t.Errorf("pre-ACTIVE transport received browser event: %+v", event)
				return nil
			}, func() { stopOnce.Do(func() { close(stopping) }); <-release }) {
				t.Fatal("attach failed")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			err := r.End(ctx)
			cancel()
			if err != context.DeadlineExceeded {
				t.Fatalf("end acknowledged before pending RTC stopped: %v", err)
			}
			awaitControl(t, stopping)
			before := r.Inspect()
			if len(before) != 1 || before[0] != (Transport{User: "pending", Session: "session-pending", SID: "PA_pending", State: "closing"}) {
				t.Fatalf("end hid pending native shutdown: %+v", before)
			}
			s.Activate()
			s.Writable()
			submitControl(t, s, ControlRequest{Action: "sync"})
			r.mu.Lock()
			active := s.active
			r.mu.Unlock()
			if active {
				t.Fatal("late activation marked ended pre-ACTIVE transport active")
			}
			if got := r.Inspect(); len(got) != 1 || got[0] != before[0] {
				t.Fatalf("late ACTIVE changed ended transport: %+v", got)
			}
			releaseOnce.Do(func() { close(release) })
			ctx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if err := r.End(ctx); err != nil {
				t.Fatal(err)
			}
			if s.Live() {
				t.Fatal("ended pre-ACTIVE transport remained live")
			}
			if got := r.Inspect(); len(got) != 0 {
				t.Fatalf("stopped pre-ACTIVE transport retained occupancy: %+v", got)
			}
		})
	}
}

func TestRoomEndWaitsForAlreadyClosingPublisherWithoutRemoteLeftEcho(t *testing.T) {
	n := newControlNetwork(t)
	s := registerControl(t, n.edge1, testClaims("guest", false, MediaPermissions{Camera: true}), "PA_guest", n.pair1.session())
	granted, sending, release, disconnected := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	var grantOnce, sendOnce, releaseOnce, disconnectOnce sync.Once
	var mu sync.Mutex
	var effective MediaPermissions
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	if !s.Attach(func(p MediaPermissions) bool {
		mu.Lock()
		effective = p
		mu.Unlock()
		if p.Camera {
			grantOnce.Do(func() { close(granted) })
		}
		return true
	}, func(ControlEvent) error {
		sendOnce.Do(func() { close(sending) })
		<-release
		return nil
	}, func() { disconnectOnce.Do(func() { close(disconnected) }) }) {
		t.Fatal("attach failed")
	}
	s.Activate()
	s.Writable()
	submitControl(t, s, ControlRequest{Action: "sync"})
	awaitControl(t, granted)
	awaitControl(t, sending)
	held := make(chan []byte, 4)
	n.pair1.replaceWriter(false, func(frame []byte) error { held <- append([]byte(nil), frame...); return nil })
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	err := n.edge1.CloseTransport(ctx, "guest", "session-guest", "PA_guest")
	cancel()
	if err != context.DeadlineExceeded {
		t.Fatalf("close did not await blocked RTC worker: %v", err)
	}
	linkFrame(t, held)
	if got := n.edge1.Inspect(); len(got) != 1 || got[0] != (Transport{User: "guest", Session: "session-guest", SID: "PA_guest", State: "closing"}) {
		t.Fatalf("closing publisher lost exact local occupancy: %+v", got)
	}
	mu.Lock()
	publishing := effective.Camera
	mu.Unlock()
	if !publishing {
		t.Fatal("test did not retain a closing publisher")
	}
	ctx, cancel = context.WithTimeout(context.Background(), 50*time.Millisecond)
	err = n.edge1.End(ctx)
	cancel()
	if err != context.DeadlineExceeded {
		t.Fatalf("end ignored already-closing publisher: %v", err)
	}
	releaseOnce.Do(func() { close(release) })
	ctx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := n.edge1.End(ctx); err != nil {
		t.Fatalf("end waited for remote cleanup instead of local RTC shutdown: %v", err)
	}
	awaitControl(t, disconnected)
	if got := n.edge1.Inspect(); len(got) != 0 {
		t.Fatalf("stopped native transport counted while only remote Left remains pending: %+v", got)
	}
	mu.Lock()
	permissions := effective
	mu.Unlock()
	if permissions != (MediaPermissions{}) {
		t.Fatalf("end acknowledged stale publication: %+v", permissions)
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer closeCancel()
	if err := n.edge1.CloseTransport(closeCtx, "guest", "session-guest", "PA_guest"); err != context.DeadlineExceeded {
		t.Fatalf("local end incorrectly completed undelivered remote Left barrier: %v", err)
	}
}

func TestRoomRegisterValidatesSignedCoordinatesWithoutReplacingExistingTransport(t *testing.T) {
	r := controlRoom(t, "origin-1")
	c := testClaims("guest", false, MediaPermissions{})
	existing := registerControl(t, r, c, "PA_guest", "")
	if same, err := r.Register(context.Background(), c, "PA_guest", ""); err != nil || same != existing {
		t.Fatalf("idempotent registration: %v %v", same, err)
	}
	for _, invalid := range []Claims{
		{User: "bad.user", Session: c.Session, Root: c.Root},
		{User: c.User, Session: "", Root: c.Root},
		{User: c.User, Session: c.Session, Root: "other-root"},
		{User: c.User, Session: c.Session, Root: c.Root, DisplayName: " padded "},
	} {
		if _, err := r.Register(context.Background(), invalid, "PA_guest", ""); err == nil {
			t.Fatalf("invalid claims accepted: %+v", invalid)
		}
	}
	if _, err := r.Register(context.Background(), c, "PA_bad_sid", ""); err == nil {
		t.Fatal("invalid SID accepted")
	}
	if _, err := r.Register(context.Background(), c, "PA_guest", "unexpected-pair"); err == nil {
		t.Fatal("root accepted bridge pair for local human")
	}
	n := newControlNetwork(t)
	if _, err := n.edge1.Register(context.Background(), c, "PA_guest", n.pair2.session()); err == nil {
		t.Fatal("foreign bridge pair accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := n.edge1.Register(ctx, c, "PA_guest", n.pair1.session()); err != context.Canceled {
		t.Fatalf("cancelled registration: %v", err)
	}
	if !existing.Live() || len(r.Inspect()) != 1 {
		t.Fatal("failed registration replaced existing transport")
	}
}
