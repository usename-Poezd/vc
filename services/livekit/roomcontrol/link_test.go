package roomcontrol

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
)

const (
	testCommandA  = "11111111-1111-4111-8111-111111111111"
	testCommandB  = "22222222-2222-4222-8222-222222222222"
	testInstanceA = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	testInstanceB = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
)

// The transport owns two bounded FIFOs. A manual bootstrap lets tests hold
// snapshot parts without scheduling a concurrent Receive on the same stream.
// Once run is called there is exactly one reader per direction.
type controlLinkPair struct {
	origin, edge             *Link
	originRoom, edgeRoom     *Room
	command, instance        string
	toEdge, toOrigin         chan []byte
	done                     chan struct{}
	stopOnce                 sync.Once
	workers                  sync.WaitGroup
	running                  bool
	mu                       sync.Mutex
	originWriter, edgeWriter func([]byte) error
	errors                   chan error
}

func newControlLinkPair(t *testing.T, origin, edge *Room, edgeID, command, instance string) *controlLinkPair {
	t.Helper()
	p := &controlLinkPair{
		originRoom: origin, edgeRoom: edge, command: command, instance: instance,
		toEdge: make(chan []byte, 512), toOrigin: make(chan []byte, 512),
		done: make(chan struct{}), errors: make(chan error, 2),
	}
	stop := func() { p.stopOnce.Do(func() { close(p.done) }) }
	var err error
	p.origin, err = origin.AttachLink("origin-1", edgeID, command, instance, func(frame []byte) error {
		return p.write(true, frame)
	}, stop)
	if err != nil {
		t.Fatal(err)
	}
	p.edge, err = edge.AttachLink("origin-1", edgeID, command, instance, func(frame []byte) error {
		return p.write(false, frame)
	}, stop)
	if err != nil {
		p.origin.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		p.close()
		finished := make(chan struct{})
		go func() { p.workers.Wait(); close(finished) }()
		awaitBus(t, finished)
	})
	return p
}

func (p *controlLinkPair) write(fromOrigin bool, frame []byte) error {
	p.mu.Lock()
	writer := p.edgeWriter
	queue := p.toOrigin
	if fromOrigin {
		writer = p.originWriter
		queue = p.toEdge
	}
	p.mu.Unlock()
	if writer != nil {
		return writer(frame)
	}
	copy := bytes.Clone(frame)
	select {
	case queue <- copy:
		return nil
	case <-p.done:
		return errors.New("link closed")
	}
}

func (p *controlLinkPair) replaceWriter(fromOrigin bool, writer func([]byte) error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if fromOrigin {
		p.originWriter = writer
	} else {
		p.edgeWriter = writer
	}
}

func (p *controlLinkPair) close() {
	p.stopOnce.Do(func() { close(p.done) })
	p.origin.Close()
	p.edge.Close()
}

func (p *controlLinkPair) session() string { return p.command + ":" + p.instance }

func linkFrame(t *testing.T, queue <-chan []byte) []byte {
	t.Helper()
	select {
	case frame := <-queue:
		return frame
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for ordered Link frame")
		return nil
	}
}

func originFrame(t *testing.T, queue <-chan []byte) ([]byte, *OriginMessage) {
	t.Helper()
	frame := linkFrame(t, queue)
	message := &OriginMessage{}
	if err := proto.Unmarshal(frame, message); err != nil {
		t.Fatal(err)
	}
	return frame, message
}

func wireFrame(t *testing.T, message proto.Message) []byte {
	t.Helper()
	frame, err := proto.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	return frame
}

func (p *controlLinkPair) bootstrap(t *testing.T) {
	t.Helper()
	for {
		frame, message := originFrame(t, p.toEdge)
		snapshot := message.GetSnapshot()
		if snapshot == nil {
			t.Fatalf("first Link output was not a snapshot: %+v", message)
		}
		if err := p.edge.Receive(frame); err != nil {
			t.Fatal(err)
		}
		if !snapshot.More {
			break
		}
	}
	ready := linkFrame(t, p.toOrigin)
	if !bytes.Equal(ready, []byte{0x0a, 0x00}) {
		t.Fatalf("Ready wire marker = %x, want 0a00", ready)
	}
	if err := p.origin.Receive(ready); err != nil {
		t.Fatal(err)
	}
	p.originRoom.mu.Lock()
	originReady := p.origin.ready
	p.originRoom.mu.Unlock()
	p.edgeRoom.mu.Lock()
	edgeReady := p.edge.ready
	p.edgeRoom.mu.Unlock()
	if !originReady || !edgeReady {
		t.Fatal("completed bootstrap did not mark both Link endpoints ready")
	}
}

func (p *controlLinkPair) run(t *testing.T) {
	t.Helper()
	if p.running {
		t.Fatal("Link transport readers started twice")
	}
	p.running = true
	p.workers.Add(2)
	pump := func(queue <-chan []byte, destination *Link) {
		defer p.workers.Done()
		defer destination.Close()
		for {
			select {
			case <-p.done:
				return
			case frame := <-queue:
				if err := destination.Receive(frame); err != nil {
					select {
					case p.errors <- err:
					default:
					}
					p.stopOnce.Do(func() { close(p.done) })
					return
				}
			}
		}
	}
	go pump(p.toEdge, p.edge)
	go pump(p.toOrigin, p.origin)
}

func TestLinkEmptySnapshotAndReadyWireCompatibility(t *testing.T) {
	endpoint, _ := startControlNATS(t, "-1")
	controlAPI(t, endpoint)
	origin := controlBus(t, endpoint, "origin-1").BindRoom("meeting")
	edge := controlBus(t, endpoint, "edge-1").BindRoom("meeting")
	p := newControlLinkPair(t, origin, edge, "edge-1", testCommandA, testInstanceA)
	frame, message := originFrame(t, p.toEdge)
	snapshot := message.GetSnapshot()
	if snapshot == nil || snapshot.More || len(snapshot.Participants) != 0 || snapshot.MeetingId != "meeting" || snapshot.OriginId != "origin-1" || snapshot.EdgeId != "edge-1" || snapshot.CommandId != testCommandA || snapshot.BridgeInstanceId != testInstanceA {
		t.Fatalf("empty room bootstrap = %+v", message)
	}
	if err := p.edge.Receive(frame); err != nil {
		t.Fatal(err)
	}
	ready := linkFrame(t, p.toOrigin)
	if !bytes.Equal(ready, []byte{10, 0}) {
		t.Fatalf("Ready = %x", ready)
	}
	if err := p.origin.Receive(ready); err != nil {
		t.Fatal(err)
	}
	origin.mu.Lock()
	originAuthority := origin.authority
	origin.mu.Unlock()
	edge.mu.Lock()
	edgeAuthority, count := edge.authority, len(edge.members)
	edge.mu.Unlock()
	if originAuthority == nil || edgeAuthority != nil || count != 0 {
		t.Fatal("bootstrap created an Edge authority or omitted the real Origin authority")
	}
}

func TestLinkSnapshotPartsPrecedeConcurrentDelta(t *testing.T) {
	admissions := make([]Admission, 17)
	for i := range admissions {
		admissions[i] = authorityAdmission(fmt.Sprintf("user-%02d", i), "origin-1", 1, i == 0, MediaPermissions{})
	}
	endpoint, _ := startControlNATS(t, "-1")
	controlAPI(t, endpoint, admissions...)
	origin := controlBus(t, endpoint, "origin-1").BindRoom("meeting")
	edge := controlBus(t, endpoint, "edge-1").BindRoom("meeting")
	var first *LocalSession
	for i, ad := range admissions {
		s := busAdmit(t, origin, ad, fmt.Sprintf("PA_user%02d", i), "")
		observeControl(t, s).activate(t)
		if i == 0 {
			first = s
		}
	}
	p := newControlLinkPair(t, origin, edge, "edge-1", testCommandA, testInstanceA)
	firstFrame, firstPart := originFrame(t, p.toEdge)
	if firstPart.GetSnapshot() == nil || !firstPart.GetSnapshot().More || len(firstPart.GetSnapshot().Participants) != 16 {
		t.Fatalf("first snapshot part = %+v", firstPart)
	}
	// The first part is held at the transport, while the Origin accepts a command.
	busControl(t, first, ControlRequest{Action: "set_hand", Raised: new(true)})
	secondFrame, secondPart := originFrame(t, p.toEdge)
	if secondPart.GetSnapshot() == nil || secondPart.GetSnapshot().More || len(secondPart.GetSnapshot().Participants) != 1 {
		t.Fatalf("delta overtook final snapshot part: %+v", secondPart)
	}
	deltaFrame, delta := originFrame(t, p.toEdge)
	if delta.GetHandChanged() == nil || !delta.GetHandChanged().Raised {
		t.Fatalf("missing post-snapshot hand delta: %+v", delta)
	}
	if err := p.edge.Receive(firstFrame); err != nil {
		t.Fatal(err)
	}
	edge.mu.Lock()
	partialCount := len(edge.members)
	edge.mu.Unlock()
	if partialCount != 0 {
		t.Fatal("partial bootstrap snapshot became visible")
	}
	if err := p.edge.Receive(secondFrame); err != nil {
		t.Fatal(err)
	}
	if err := p.edge.Receive(deltaFrame); err != nil {
		t.Fatal(err)
	}
	edge.mu.Lock()
	count := len(edge.members)
	member := edge.members[admissions[0].User]
	hand := member != nil && member.HandRaised
	edge.mu.Unlock()
	if count != 17 || !hand {
		t.Fatalf("atomic snapshot/delta result: count=%d, hand=%t", count, hand)
	}
	ready := linkFrame(t, p.toOrigin)
	if !bytes.Equal(ready, []byte{10, 0}) {
		t.Fatalf("Ready = %x", ready)
	}
	if err := p.origin.Receive(ready); err != nil {
		t.Fatal(err)
	}
}

func TestLinkEarlySyncWaitsForActiveAndWritableInEitherOrder(t *testing.T) {
	for _, order := range []string{"active-first", "writable-first"} {
		t.Run(order, func(t *testing.T) {
			ad := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{Camera: true})
			n := newControlNetwork(t, ad)
			s := busAdmit(t, n.edge1, ad, "PA_guest", n.pair1.session())
			o := observeControl(t, s)
			busControl(t, s, ControlRequest{Action: "sync"})
			busControl(t, s, ControlRequest{Action: "sync"})
			if order == "active-first" {
				s.Activate()
				s.Writable()
			} else {
				s.Writable()
				s.Activate()
			}
			event := o.next(t)
			if event.Event != "snapshot" || event.Participation == nil || event.Participation.Count != 1 || event.Participation.Self.User != ad.User || !reflect.DeepEqual(event.Participation.Roster, []string{ad.User}) {
				t.Fatalf("early sync was lost or a delta preceded it: %+v", event)
			}
			o.waitPermissions(t, ad.Defaults)
			busControl(t, s, ControlRequest{Action: "set_hand", Raised: new(true)})
			if next := o.next(t); next.Event != "hand_changed" || next.Raised == nil || !*next.Raised {
				t.Fatalf("early sync was replayed more than once: %+v", next)
			}
		})
	}
}

func TestLinkTracklessFanoutIdempotencePrivacyAndExactTargetSID(t *testing.T) {
	host := authorityAdmission("host", "origin-1", 1, true, MediaPermissions{})
	guest := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{})
	other := authorityAdmission("other", "edge-2", 1, false, MediaPermissions{})
	guest.DisplayName, other.DisplayName = "Одинаковое имя", "Одинаковое имя"
	n := newControlNetwork(t, host, guest, other)
	h := observeControl(t, busAdmit(t, n.origin, host, "PA_host", ""))
	h.activate(t)
	g := observeControl(t, busAdmit(t, n.edge1, guest, "PA_guest", n.pair1.session()))
	g.activate(t)
	joined := h.event(t, "participant_joined")
	if joined.User != guest.User || joined.Participant == nil || joined.Participant.SID != "PA_guest" || joined.DisplayName != guest.DisplayName {
		t.Fatalf("host joined disclosure = %+v", joined)
	}
	o := observeControl(t, busAdmit(t, n.edge2, other, "PA_other", n.pair2.session()))
	o.activate(t)
	guestJoined := g.event(t, "participant_joined")
	if guestJoined.User != other.User || guestJoined.Participant != nil || guestJoined.DisplayName != other.DisplayName {
		t.Fatalf("guest joined leaked rights or lost name: %+v", guestJoined)
	}
	for _, observer := range []*controlObserver{h, g, o} {
		p := observer.sync(t)
		if p.Count != 3 || p.DisplayNames[guest.User] != guest.DisplayName || p.DisplayNames[other.User] != other.DisplayName {
			t.Fatalf("roster/names = %+v", p)
		}
		if observer != h && p.Participants != nil {
			t.Fatal("guest snapshot disclosed participant SIDs/rights")
		}
	}
	for _, raised := range []bool{true, true, false} {
		busControl(t, g.session, ControlRequest{Action: "set_hand", Raised: new(raised)})
	}
	for _, observer := range []*controlObserver{h, g, o} {
		for _, raised := range []bool{true, false} {
			event := observer.next(t)
			if event.Event != "hand_changed" || event.User != guest.User || event.Raised == nil || *event.Raised != raised {
				t.Fatalf("hand stream = %+v, want %t", event, raised)
			}
		}
	}
	busControl(t, g.session, ControlRequest{Action: "set_permission", User: other.User, SID: "PA_other", Source: "camera", Allowed: new(true)})
	if event := g.next(t); event.Event != "error" || event.Error != "forbidden" {
		t.Fatalf("guest command response = %+v", event)
	}
	for _, source := range []string{"microphone", "camera", "screen"} {
		busControl(t, h.session, ControlRequest{Action: "set_permission", User: guest.User, SID: "PA_guest", Source: source, Allowed: new(true)})
		event := h.event(t, "permissions_changed")
		if event.Participant == nil || event.Participant.SID != "PA_guest" {
			t.Fatalf("host permission event = %+v", event)
		}
	}
	g.waitPermissions(t, MediaPermissions{true, true, true})
	replacement := observeControl(t, busAdmit(t, n.edge1, guest, "PA_replacement", n.pair1.session()))
	awaitBus(t, g.disconnected)
	replacement.activate(t)
	busControl(t, h.session, ControlRequest{Action: "set_permission", User: guest.User, SID: "PA_guest", Source: "camera", Allowed: new(false)})
	if event := h.event(t, "error"); event.Error != "stale_session" {
		t.Fatalf("old target SID response = %+v", event)
	}
	replacement.waitPermissions(t, MediaPermissions{true, true, true})
	for _, observer := range []*controlObserver{replacement, o} {
		busControl(t, observer.session, ControlRequest{Action: "sync"})
		for {
			event := observer.next(t)
			if event.Event == "permissions_changed" || event.Event == "error" || event.Participant != nil {
				t.Fatalf("private decision leaked to guest: %+v", event)
			}
			if event.Event == "snapshot" {
				break
			}
		}
	}
	replacement.session.Close()
	if event := h.event(t, "participant_left"); event.User != guest.User {
		t.Fatalf("left = %+v", event)
	}
	if p := h.sync(t); p.Count != 2 || len(p.Hands) != 0 {
		t.Fatalf("left retained visible state: %+v", p)
	}
}

func TestLinkCloseClearsOnlyItsEdgeIncludingPreActiveAndUnblocksWaiter(t *testing.T) {
	host := authorityAdmission("host", "origin-1", 1, true, MediaPermissions{})
	active := authorityAdmission("active", "edge-1", 1, false, MediaPermissions{Microphone: true})
	pending := authorityAdmission("pending", "edge-1", 1, false, MediaPermissions{})
	waiting := authorityAdmission("waiting", "edge-1", 1, false, MediaPermissions{})
	other := authorityAdmission("other", "edge-2", 1, false, MediaPermissions{Camera: true})
	n := newControlNetwork(t, host, active, pending, waiting, other)
	h := observeControl(t, busAdmit(t, n.origin, host, "PA_host", ""))
	h.activate(t)
	a := observeControl(t, busAdmit(t, n.edge1, active, "PA_active", n.pair1.session()))
	a.activate(t)
	p := observeControl(t, busAdmit(t, n.edge1, pending, "PA_pending", n.pair1.session()))
	o := observeControl(t, busAdmit(t, n.edge2, other, "PA_other", n.pair2.session()))
	o.activate(t)
	reserveSent := make(chan struct{})
	var once sync.Once
	n.pair1.replaceWriter(false, func(frame []byte) error {
		var message EdgeMessage
		if err := proto.Unmarshal(frame, &message); err != nil {
			return err
		}
		if message.GetReserve() != nil {
			once.Do(func() { close(reserveSent) })
			return nil
		}
		select {
		case n.pair1.toOrigin <- bytes.Clone(frame):
			return nil
		case <-n.pair1.done:
			return errors.New("closed")
		}
	})
	result := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_, err := n.edge1.Admit(ctx, waiting.User, waiting.Join, "PA_waiting", n.pair1.session())
		result <- err
	}()
	awaitBus(t, reserveSent)
	n.pair1.origin.Close()
	awaitBus(t, n.pair1.done)
	awaitBus(t, a.disconnected)
	awaitBus(t, p.disconnected)
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("broken Link admitted waiting reserve")
		}
	case <-time.After(4 * time.Second):
		t.Fatal("broken Link did not release admission waiter")
	}
	if a.session.Live() || p.session.Live() || !h.session.Live() || !o.session.Live() {
		t.Fatal("Link loss disconnected wrong registrations")
	}
	if a.permissionsNow() != (MediaPermissions{}) || !o.permissionsNow().Camera {
		t.Fatal("Link loss left stale publication or revoked another Edge")
	}
	if event := h.event(t, "participant_left"); event.User != active.User {
		t.Fatalf("lost Edge leave = %+v", event)
	}
	if snapshot := h.sync(t); !reflect.DeepEqual(snapshot.Roster, []string{"host", "other"}) {
		t.Fatalf("lost Edge retained presence: %+v", snapshot)
	}
	n.edge1.mu.Lock()
	locals, members := len(n.edge1.locals), len(n.edge1.members)
	n.edge1.mu.Unlock()
	if locals != 0 || members != 0 {
		t.Fatalf("lost Edge retains locals=%d, members=%d", locals, members)
	}
}

func TestLinkReplacementFencesLateReceiveCloseAndOldBridgeCredentials(t *testing.T) {
	guest := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{Microphone: true})
	other := authorityAdmission("other", "edge-2", 1, false, MediaPermissions{})
	n := newControlNetwork(t, guest, other)
	g := observeControl(t, busAdmit(t, n.edge1, guest, "PA_guest", n.pair1.session()))
	g.activate(t)
	o := observeControl(t, busAdmit(t, n.edge2, other, "PA_other", n.pair2.session()))
	o.activate(t)
	busControl(t, g.session, ControlRequest{Action: "set_hand", Raised: new(true)})
	o.event(t, "hand_changed")
	old := n.pair1
	fresh := newControlLinkPair(t, n.origin, n.edge1, "edge-1", testCommandB, testInstanceB)
	fresh.bootstrap(t)
	fresh.run(t)
	awaitBus(t, g.disconnected)
	old.origin.Close()
	old.edge.Close()
	_ = old.origin.Receive(wireFrame(t, &EdgeMessage{Payload: &EdgeMessage_Left{Left: &Ref{UserId: guest.User, ParticipantSid: "PA_guest"}}}))
	_ = old.edge.Receive(wireFrame(t, &OriginMessage{Payload: &OriginMessage_Ended{Ended: &RoomEnded{}}}))
	n.edge1.mu.Lock()
	current, ended := n.edge1.upstream == fresh.edge, n.edge1.ended
	n.edge1.mu.Unlock()
	if !current || ended || !o.session.Live() {
		t.Fatal("late callbacks from replaced Link changed the live pair")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := n.edge1.Admit(ctx, guest.User, guest.Join, "PA_oldclaim", old.session()); err == nil {
		t.Fatal("old Bridge pair credential admitted human")
	}
	resumed := observeControl(t, busAdmit(t, n.edge1, guest, "PA_new", fresh.session()))
	if snapshot := resumed.activate(t); snapshot.Count != 2 || !reflect.DeepEqual(snapshot.Roster, []string{"guest", "other"}) {
		t.Fatalf("new pair snapshot = %+v", snapshot)
	}
	if p := o.sync(t); p.Count != 2 {
		t.Fatalf("replacement lost other Edge: %+v", p)
	}
}

func TestLinkCancelledReservationSendsExactLeaveAfterReserve(t *testing.T) {
	ad := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{Camera: true})
	n := newControlNetwork(t, ad)
	reserved := make(chan []byte, 1)
	left := make(chan []byte, 1)
	n.pair1.replaceWriter(false, func(frame []byte) error {
		var message EdgeMessage
		if err := proto.Unmarshal(frame, &message); err != nil {
			return err
		}
		switch {
		case message.GetReserve() != nil:
			reserved <- bytes.Clone(frame)
		case message.GetLeft() != nil:
			left <- bytes.Clone(frame)
		default:
			return errors.New("unexpected cancellation frame")
		}
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := n.edge1.Admit(ctx, ad.User, ad.Join, "PA_cancelled", n.pair1.session())
		result <- err
	}()
	reserve := linkFrame(t, reserved)
	cancel()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("cancelled admission succeeded")
		}
	case <-time.After(4 * time.Second):
		t.Fatal("cancelled admission remained blocked")
	}
	leave := linkFrame(t, left)
	// Deliver the accepted reservation only after its local waiter has gone away.
	if err := n.pair1.origin.Receive(reserve); err != nil {
		t.Fatal(err)
	}
	if err := n.pair1.origin.Receive(leave); err != nil {
		t.Fatal(err)
	}
	occupancyQuery(t, n.api, "edge-1", "meeting", "empty")
	// A second reservation is a FIFO barrier after the cancelled SID's leave.
	n.pair1.replaceWriter(false, nil)
	fresh := observeControl(t, busAdmit(t, n.edge1, ad, "PA_fresh", n.pair1.session()))
	if snapshot := fresh.activate(t); snapshot.Count != 1 {
		t.Fatalf("cancelled reserve became visible: %+v", snapshot)
	}
}

func TestLinkCloseBeforeActiveNeverAnnouncesJoinOrRetiresNewSID(t *testing.T) {
	host := authorityAdmission("host", "origin-1", 1, true, MediaPermissions{})
	guest := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{})
	n := newControlNetwork(t, host, guest)
	h := observeControl(t, busAdmit(t, n.origin, host, "PA_host", ""))
	h.activate(t)
	failed := busAdmit(t, n.edge1, guest, "PA_failed", n.pair1.session())
	failed.Close()
	failed.Activate()
	if failed.Live() || failed.Attach(func(MediaPermissions) bool { return true }, func(ControlEvent) error { return nil }, func() {}) {
		t.Fatal("closed pre-ACTIVE registration attached or became live")
	}
	fresh := observeControl(t, busAdmit(t, n.edge1, guest, "PA_fresh", n.pair1.session()))
	fresh.activate(t)
	failed.Close()
	if event := h.next(t); event.Event != "participant_joined" || event.Participant == nil || event.Participant.SID != "PA_fresh" {
		t.Fatalf("failed reservation announced public presence: %+v", event)
	}
	if snapshot := h.sync(t); snapshot.Count != 2 || !fresh.session.Live() {
		t.Fatal("late rollback removed replacement")
	}
}

func TestLinkWriterFailureClosesBothDirections(t *testing.T) {
	for _, fromOrigin := range []bool{true, false} {
		t.Run(fmt.Sprintf("origin-writer=%t", fromOrigin), func(t *testing.T) {
			ad := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{Camera: true})
			n := newControlNetwork(t, ad)
			g := observeControl(t, busAdmit(t, n.edge1, ad, "PA_guest", n.pair1.session()))
			g.activate(t)
			n.pair1.replaceWriter(fromOrigin, func([]byte) error { return errors.New("transport write failed") })
			busControl(t, g.session, ControlRequest{Action: "set_hand", Raised: new(true)})
			awaitBus(t, n.pair1.done)
			awaitBus(t, g.disconnected)
			if g.session.Live() || g.permissionsNow() != (MediaPermissions{}) {
				t.Fatal("writer failure left managed human live")
			}
		})
	}
}

func TestLinkQueueOverflowFailsRatherThanDroppingTransitions(t *testing.T) {
	host := authorityAdmission("host", "origin-1", 1, true, MediaPermissions{})
	n := newControlNetwork(t, host)
	s := busAdmit(t, n.origin, host, "PA_host", "")
	observeControl(t, s)
	s.Activate()
	blocked := make(chan struct{})
	var once sync.Once
	n.pair1.replaceWriter(true, func([]byte) error {
		once.Do(func() { close(blocked) })
		<-n.pair1.done
		return errors.New("blocked transport stopped")
	})
	busControl(t, s, ControlRequest{Action: "set_hand", Raised: new(true)})
	awaitBus(t, blocked)
	for i := range 130 {
		busControl(t, s, ControlRequest{Action: "set_hand", Raised: new(i%2 != 0)})
	}
	awaitBus(t, n.pair1.done)
	if !s.Live() {
		t.Fatal("slow Edge overflow disconnected Origin-local human")
	}
	n.origin.mu.Lock()
	oldPresent := n.origin.links["edge-1"] == n.pair1.origin
	n.origin.mu.Unlock()
	if oldPresent {
		t.Fatal("overflowed Link remained registered")
	}
}

func TestLinkApplyFailureBreaksEdgeButOriginFailureIsLocal(t *testing.T) {
	for _, onEdge := range []bool{true, false} {
		t.Run(fmt.Sprintf("edge=%t", onEdge), func(t *testing.T) {
			host := authorityAdmission("host", "origin-1", 1, true, MediaPermissions{})
			ad := authorityAdmission("guest", "origin-1", 1, false, MediaPermissions{})
			if onEdge {
				ad.Node = "edge-1"
			}
			other := authorityAdmission("other", "edge-2", 1, false, MediaPermissions{})
			n := newControlNetwork(t, host, ad, other)
			h := observeControl(t, busAdmit(t, n.origin, host, "PA_host", ""))
			h.activate(t)
			o := observeControl(t, busAdmit(t, n.edge2, other, "PA_other", n.pair2.session()))
			o.activate(t)
			r, session := n.origin, ""
			if onEdge {
				r, session = n.edge1, n.pair1.session()
			}
			g := busAdmit(t, r, ad, "PA_guest", session)
			disconnected := make(chan struct{})
			var once sync.Once
			if !g.Attach(func(p MediaPermissions) bool { return !p.Camera }, func(ControlEvent) error { return nil }, func() { once.Do(func() { close(disconnected) }) }) {
				t.Fatal("attach failed before rights changed")
			}
			g.Activate()
			g.Writable()
			// Read the authoritative joined event, not an earlier unrelated join.
			for h.event(t, "participant_joined").User != ad.User {
			}
			busControl(t, h.session, ControlRequest{Action: "set_permission", User: ad.User, SID: "PA_guest", Source: "camera", Allowed: new(true)})
			awaitBus(t, disconnected)
			if onEdge {
				awaitBus(t, n.pair1.done)
			}
			if !h.session.Live() || !o.session.Live() || g.Live() {
				t.Fatal("apply failure did not isolate its transport/pair")
			}
			if !onEdge {
				n.origin.mu.Lock()
				linked := n.origin.links["edge-1"] == n.pair1.origin
				n.origin.mu.Unlock()
				if !linked {
					t.Fatal("Origin-local apply failure broke unrelated Bridge")
				}
			}
		})
	}
}

func TestLinkBrowserDeliveryFailureDoesNotBreakHealthyRecipients(t *testing.T) {
	host := authorityAdmission("host", "origin-1", 1, true, MediaPermissions{})
	guest := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{})
	other := authorityAdmission("other", "edge-2", 1, false, MediaPermissions{})
	n := newControlNetwork(t, host, guest, other)
	h := observeControl(t, busAdmit(t, n.origin, host, "PA_host", ""))
	h.activate(t)
	o := observeControl(t, busAdmit(t, n.edge2, other, "PA_other", n.pair2.session()))
	o.activate(t)
	g := busAdmit(t, n.edge1, guest, "PA_guest", n.pair1.session())
	disconnected := make(chan struct{})
	var once sync.Once
	if !g.Attach(func(MediaPermissions) bool { return true }, func(ControlEvent) error { return errors.New("browser disconnected") }, func() { once.Do(func() { close(disconnected) }) }) {
		t.Fatal("attach failed")
	}
	g.Activate()
	g.Writable()
	busControl(t, g, ControlRequest{Action: "sync"})
	awaitBus(t, disconnected)
	for _, observer := range []*controlObserver{h, o} {
		joined := observer.event(t, "participant_joined")
		for joined.User != guest.User {
			joined = observer.event(t, "participant_joined")
		}
		left := observer.event(t, "participant_left")
		if joined.User != guest.User || left.User != guest.User {
			t.Fatalf("failed fanout changed order: %+v, %+v", joined, left)
		}
	}
	n.edge1.mu.Lock()
	healthy := n.edge1.upstream == n.pair1.edge && n.pair1.edge.ready
	n.edge1.mu.Unlock()
	if !healthy || !h.session.Live() || !o.session.Live() {
		t.Fatal("browser delivery error broke inter-server Link")
	}
}

func TestLinkEndUnblocksPendingAdmissionAndRemainsTerminalAcrossPairReplacement(t *testing.T) {
	ad := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{Camera: true})
	local := authorityAdmission("origin-user", "origin-1", 1, true, MediaPermissions{})
	n := newControlNetwork(t, ad, local)
	reserved := make(chan struct{})
	var once sync.Once
	n.pair1.replaceWriter(false, func(frame []byte) error {
		var message EdgeMessage
		if err := proto.Unmarshal(frame, &message); err != nil {
			return err
		}
		if message.GetReserve() != nil {
			once.Do(func() { close(reserved) })
			return nil
		}
		return errors.New("unexpected terminal admission frame")
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { _, err := n.edge1.Admit(ctx, ad.User, ad.Join, "PA_waiting", n.pair1.session()); result <- err }()
	awaitBus(t, reserved)
	response, err := n.api.Request("roomctl.origin-1.lifecycle", []byte(`{"version":1,"meeting_id":"meeting","state":"ended"}`), time.Second)
	if err != nil || string(response.Data) != "ok" {
		t.Fatalf("lifecycle end = %v, %v", response, err)
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("room end allowed pending admission")
		}
	case <-time.After(4 * time.Second):
		t.Fatal("room end did not release pending admission")
	}
	if _, err := n.edge1.Admit(context.Background(), ad.User, ad.Join, "PA_late", n.pair1.session()); err == nil {
		t.Fatal("terminal Edge admitted late registration")
	}
	n.pair1.close()
	stopped := make(chan struct{})
	link, err := n.origin.AttachLink("origin-1", "edge-1", testCommandB, testInstanceB, func([]byte) error { return nil }, func() { close(stopped) })
	if err == nil {
		link.Close()
		awaitBus(t, stopped)
	}
	n.origin.mu.Lock()
	terminal := n.origin.ended
	n.origin.mu.Unlock()
	if !terminal {
		t.Fatal("pair replacement cleared room terminal latch")
	}
	// Either refusal or a terminal bootstrap is allowed; neither may restore admissions.
	if _, err := n.origin.Admit(context.Background(), local.User, local.Join, "PA_origin", ""); err == nil {
		t.Fatal("terminal Origin admitted a new registration")
	}
}

func TestLinkBrowserQueueOverflowDisconnectsOnlySlowHuman(t *testing.T) {
	host := authorityAdmission("host", "origin-1", 1, true, MediaPermissions{})
	slow := authorityAdmission("slow", "edge-1", 1, false, MediaPermissions{})
	n := newControlNetwork(t, host, slow)
	h := observeControl(t, busAdmit(t, n.origin, host, "PA_host", ""))
	h.activate(t)
	s := busAdmit(t, n.edge1, slow, "PA_slow", n.pair1.session())
	entered, release, disconnected := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var enterOnce, releaseOnce, disconnectOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	if !s.Attach(func(MediaPermissions) bool { return true }, func(ControlEvent) error {
		enterOnce.Do(func() { close(entered) })
		<-release
		return nil
	}, func() { disconnectOnce.Do(func() { close(disconnected) }) }) {
		t.Fatal("slow admission did not attach")
	}
	s.Activate()
	s.Writable()
	busControl(t, s, ControlRequest{Action: "sync"})
	awaitBus(t, entered)
	// Every snapshot is non-droppable browser work, on the same session FIFO.
	for range 130 {
		busControl(t, s, ControlRequest{Action: "sync"})
	}
	if s.Live() {
		t.Fatal("overflowed browser queue retained managed human")
	}
	releaseOnce.Do(func() { close(release) })
	awaitBus(t, disconnected)
	for h.event(t, "participant_left").User != slow.User {
	}
	if snapshot := h.sync(t); snapshot.Count != 1 || !h.session.Live() {
		t.Fatal("slow browser queue disconnected healthy host")
	}
	n.edge1.mu.Lock()
	healthy := n.edge1.upstream == n.pair1.edge && n.pair1.edge.ready
	n.edge1.mu.Unlock()
	if !healthy {
		t.Fatal("browser queue overflow broke Bridge")
	}
}

func TestLinkSDKResumePreservesDecisionsManualJoinResetsAndRoomDestructionClearsHistory(t *testing.T) {
	host := authorityAdmission("host", "origin-1", 1, true, MediaPermissions{})
	guest := authorityAdmission("guest", "edge-1", 1, false, MediaPermissions{Microphone: true, Camera: true})
	manual := authorityAdmission("guest", "edge-1", 2, false, guest.Defaults)
	manual.Join = "join-guest-manual"
	n := newControlNetwork(t, host, guest, manual)
	h := observeControl(t, busAdmit(t, n.origin, host, "PA_host", ""))
	h.activate(t)
	g := observeControl(t, busAdmit(t, n.edge1, guest, "PA_guest", n.pair1.session()))
	g.activate(t)
	busControl(t, g.session, ControlRequest{Action: "set_hand", Raised: new(true)})
	h.event(t, "hand_changed")
	for _, change := range []struct {
		source  string
		allowed bool
	}{{"microphone", false}, {"screen", true}} {
		busControl(t, h.session, ControlRequest{Action: "set_permission", User: guest.User, SID: "PA_guest", Source: change.source, Allowed: new(change.allowed)})
		h.event(t, "permissions_changed")
	}
	g.waitPermissions(t, MediaPermissions{Camera: true, Screen: true})
	g.session.Close()
	if event := h.event(t, "participant_left"); event.User != guest.User {
		t.Fatalf("guest leave = %+v", event)
	}
	if p := h.sync(t); len(p.Hands) != 0 {
		t.Fatal("departed SDK session kept visible hand")
	}
	resumed := observeControl(t, busAdmit(t, n.edge1, guest, "PA_resume", n.pair1.session()))
	if p := resumed.activate(t); !p.Self.Hand {
		t.Fatal("same-generation SDK resume lost retained hand")
	}
	resumed.waitPermissions(t, MediaPermissions{Camera: true, Screen: true})
	fresh := observeControl(t, busAdmit(t, n.edge1, manual, "PA_manual", n.pair1.session()))
	awaitBus(t, resumed.disconnected)
	if p := fresh.activate(t); p.Self.Hand {
		t.Fatal("manual generation preserved old hand")
	}
	fresh.waitPermissions(t, MediaPermissions{Camera: true})
	// Actual Room destruction, unlike SDK resume or Bridge replacement, owns history.
	n.originBus.UnbindRoom(n.origin)
	n.edgeBus1.UnbindRoom(n.edge1)
	n.origin = n.originBus.BindRoom("meeting")
	n.edge1 = n.edgeBus1.BindRoom("meeting")
	pair := newControlLinkPair(t, n.origin, n.edge1, "edge-1", testCommandB, testInstanceB)
	pair.bootstrap(t)
	pair.run(t)
	rebuilt := observeControl(t, busAdmit(t, n.edge1, guest, "PA_rebuilt", pair.session()))
	if p := rebuilt.activate(t); p.Count != 1 || p.Self.Hand {
		t.Fatalf("fresh actual room retained history: %+v", p)
	}
	rebuilt.waitPermissions(t, guest.Defaults)
}

func TestLinkLargeBrowserSnapshotPreservesSortedRosterNamesAndPrivacy(t *testing.T) {
	const count = 512
	admissions := make([]Admission, count)
	for i := range admissions {
		admissions[i] = authorityAdmission(fmt.Sprintf("user-%03d", i), "origin-1", 1, i == 0, MediaPermissions{})
		admissions[i].DisplayName = strings.Repeat("Я", 64)
	}
	endpoint, _ := startControlNATS(t, "-1")
	controlAPI(t, endpoint, admissions...)
	r := controlBus(t, endpoint, "origin-1").BindRoom("meeting")
	var host, guest *controlObserver
	for i, ad := range admissions {
		o := observeControl(t, busAdmit(t, r, ad, fmt.Sprintf("PA_user%03d", i), ""))
		o.session.Activate()
		o.session.Writable()
		if i == 0 {
			host = o
		}
		if i == count-1 {
			guest = o
		}
	}
	for _, o := range []*controlObserver{host, guest} {
		p := o.sync(t)
		if p.Count != count || len(p.Roster) != count || !sort.StringsAreSorted(p.Roster) {
			t.Fatalf("snapshot truncated or unsorted: %+v", p)
		}
		seen := make(map[string]bool)
		for _, user := range p.Roster {
			if seen[user] {
				t.Fatalf("duplicate snapshot member %q", user)
			}
			seen[user] = true
		}
		if o == host && (p.Participants == nil || len(*p.Participants) != count-1) {
			t.Fatal("large host snapshot lost participants")
		}
		if o == guest && p.Participants != nil {
			t.Fatal("large guest snapshot disclosed rights")
		}
	}
}
