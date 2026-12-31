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
		awaitControl(t, finished)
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
	origin, edge := controlRoom(t, "origin-1"), controlRoom(t, "edge-1")
	p := newControlLinkPair(t, origin, edge, "edge-1", testCommandA, testInstanceA)
	frame, message := originFrame(t, p.toEdge)
	s := message.GetSnapshot()
	if s == nil || s.More || len(s.Participants) != 0 || s.MeetingId != "meeting" || s.OriginId != "origin-1" || s.EdgeId != "edge-1" || s.CommandId != testCommandA || s.BridgeInstanceId != testInstanceA {
		t.Fatalf("empty bootstrap: %+v", message)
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
	p.run(t)
	guest := observeControl(t, registerControl(t, edge, testClaims("guest", false, MediaPermissions{}), "PA_guest", p.session()))
	if snapshot := guest.activate(t); snapshot.Count != 1 {
		t.Fatalf("empty snapshot failed to unlock registration: %+v", snapshot)
	}
}

func TestLinkSnapshotPartsPrecedeConcurrentDelta(t *testing.T) {
	origin, edge := controlRoom(t, "origin-1"), controlRoom(t, "edge-1")
	var first *LocalSession
	for i := range 17 {
		claims := testClaims(fmt.Sprintf("user-%02d", i), i == 0, MediaPermissions{})
		o := observeControl(t, registerControl(t, origin, claims, fmt.Sprintf("PA_user%02d", i), ""))
		o.activate(t)
		if i == 0 {
			first = o.session
		}
	}
	p := newControlLinkPair(t, origin, edge, "edge-1", testCommandA, testInstanceA)
	a, firstPart := originFrame(t, p.toEdge)
	if firstPart.GetSnapshot() == nil || !firstPart.GetSnapshot().More || len(firstPart.GetSnapshot().Participants) != 16 {
		t.Fatalf("first part: %+v", firstPart)
	}
	submitControl(t, first, ControlRequest{Action: "set_hand", Raised: new(true)})
	b, lastPart := originFrame(t, p.toEdge)
	if lastPart.GetSnapshot() == nil || lastPart.GetSnapshot().More || len(lastPart.GetSnapshot().Participants) != 1 {
		t.Fatalf("delta overtook final snapshot: %+v", lastPart)
	}
	c, delta := originFrame(t, p.toEdge)
	if delta.GetHandChanged() == nil || !delta.GetHandChanged().Raised {
		t.Fatalf("missing ordered delta: %+v", delta)
	}
	if err := p.edge.Receive(a); err != nil {
		t.Fatal(err)
	}
	edge.mu.Lock()
	partial := len(edge.members)
	edge.mu.Unlock()
	if partial != 0 {
		t.Fatal("partial bootstrap snapshot became visible")
	}
	for _, frame := range [][]byte{b, c} {
		if err := p.edge.Receive(frame); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.origin.Receive(linkFrame(t, p.toOrigin)); err != nil {
		t.Fatal(err)
	}
	p.run(t)
	o := observeControl(t, registerControl(t, edge, testClaims("new", false, MediaPermissions{}), "PA_new", p.session()))
	if snapshot := o.activate(t); snapshot.Count != 18 || !reflect.DeepEqual(snapshot.Hands, []Hand{{User: "user-00"}}) {
		t.Fatalf("snapshot/delta lost state: %+v", snapshot)
	}
}

func TestLinkEarlySyncWaitsForActiveAndWritableInEitherOrder(t *testing.T) {
	for _, order := range []string{"active-first", "writable-first"} {
		t.Run(order, func(t *testing.T) {
			n := newControlNetwork(t)
			claims := testClaims("guest", false, MediaPermissions{Camera: true})
			s := registerControl(t, n.edge1, claims, "PA_guest", n.pair1.session())
			o := observeControl(t, s)
			submitControl(t, s, ControlRequest{Action: "sync"})
			submitControl(t, s, ControlRequest{Action: "sync"})
			if order == "active-first" {
				s.Activate()
			} else {
				s.Writable()
			}
			select {
			case event := <-o.events:
				t.Fatalf("premature sync: %+v", event)
			default:
			}
			if order == "active-first" {
				s.Writable()
			} else {
				s.Activate()
			}
			event := o.next(t)
			if event.Event != "snapshot" || event.Participation == nil || event.Participation.Count != 1 || event.Participation.Self.User != claims.User {
				t.Fatalf("early sync lost: %+v", event)
			}
			o.waitPermissions(t, claims.Defaults)
			submitControl(t, s, ControlRequest{Action: "set_hand", Raised: new(true)})
			if next := o.next(t); next.Event != "hand_changed" || next.Raised == nil || !*next.Raised {
				t.Fatalf("early sync replayed: %+v", next)
			}
		})
	}
}

func TestLinkTracklessFanoutIdempotencePrivacyAndExactTargetSID(t *testing.T) {
	n := newControlNetwork(t)
	host := testClaims("host", true, MediaPermissions{})
	guest := testClaims("guest", false, MediaPermissions{})
	other := testClaims("other", false, MediaPermissions{})
	guest.DisplayName, other.DisplayName = "Одинаковое имя", "Одинаковое имя"
	h := observeControl(t, registerControl(t, n.origin, host, "PA_host", ""))
	h.activate(t)
	g := observeControl(t, registerControl(t, n.edge1, guest, "PA_guest", n.pair1.session()))
	g.activate(t)
	if joined := h.event(t, "participant_joined"); joined.User != guest.User || joined.Participant == nil || joined.Participant.SID != "PA_guest" || joined.DisplayName != guest.DisplayName {
		t.Fatalf("host disclosure: %+v", joined)
	}
	o := observeControl(t, registerControl(t, n.edge2, other, "PA_other", n.pair2.session()))
	o.activate(t)
	if joined := g.event(t, "participant_joined"); joined.User != other.User || joined.Participant != nil || joined.DisplayName != other.DisplayName {
		t.Fatalf("guest disclosure: %+v", joined)
	}
	for _, observer := range []*controlObserver{h, g, o} {
		p := observer.sync(t)
		if p.Count != 3 || p.DisplayNames[guest.User] != guest.DisplayName || p.DisplayNames[other.User] != other.DisplayName {
			t.Fatalf("roster/names: %+v", p)
		}
		if observer != h && p.Participants != nil {
			t.Fatal("guest snapshot leaked rights")
		}
	}
	for _, raised := range []bool{true, true, false} {
		submitControl(t, g.session, ControlRequest{Action: "set_hand", Raised: new(raised)})
	}
	for _, observer := range []*controlObserver{h, g, o} {
		for _, raised := range []bool{true, false} {
			event := observer.next(t)
			if event.Event != "hand_changed" || event.User != guest.User || event.Raised == nil || *event.Raised != raised {
				t.Fatalf("hand stream: %+v", event)
			}
		}
	}
	submitControl(t, g.session, ControlRequest{Action: "set_permission", User: other.User, SID: "PA_other", Source: "camera", Allowed: new(true)})
	if event := g.next(t); event.Event != "error" || event.Error != "forbidden" {
		t.Fatalf("guest command: %+v", event)
	}
	for _, source := range []string{"microphone", "camera", "screen"} {
		submitControl(t, h.session, ControlRequest{Action: "set_permission", User: guest.User, SID: "PA_guest", Source: source, Allowed: new(true)})
		if event := h.event(t, "permissions_changed"); event.Participant == nil || event.Participant.SID != "PA_guest" {
			t.Fatalf("host rights: %+v", event)
		}
	}
	g.waitPermissions(t, MediaPermissions{true, true, true})
	if err := n.edge1.CloseTransport(context.Background(), guest.User, guest.Session, "PA_guest"); err != nil {
		t.Fatal(err)
	}
	replacement := observeControl(t, registerControl(t, n.edge1, guest, "PA_replacement", n.pair1.session()))
	replacement.activate(t)
	submitControl(t, h.session, ControlRequest{Action: "set_permission", User: guest.User, SID: "PA_guest", Source: "camera", Allowed: new(false)})
	if event := h.event(t, "error"); event.Error != "stale_session" {
		t.Fatalf("stale target: %+v", event)
	}
	replacement.waitPermissions(t, MediaPermissions{true, true, true})
	for _, observer := range []*controlObserver{replacement, o} {
		submitControl(t, observer.session, ControlRequest{Action: "sync"})
		for {
			event := observer.next(t)
			if event.Event == "permissions_changed" || event.Event == "error" || event.Participant != nil {
				t.Fatalf("private decision leaked: %+v", event)
			}
			if event.Event == "snapshot" {
				break
			}
		}
	}
}

func TestLinkCloseClearsOnlyItsEdgeIncludingPreActive(t *testing.T) {
	n := newControlNetwork(t)
	h := observeControl(t, registerControl(t, n.origin, testClaims("host", true, MediaPermissions{}), "PA_host", ""))
	h.activate(t)
	a := observeControl(t, registerControl(t, n.edge1, testClaims("active", false, MediaPermissions{Microphone: true}), "PA_active", n.pair1.session()))
	a.activate(t)
	p := observeControl(t, registerControl(t, n.edge1, testClaims("pending", false, MediaPermissions{}), "PA_pending", n.pair1.session()))
	o := observeControl(t, registerControl(t, n.edge2, testClaims("other", false, MediaPermissions{Camera: true}), "PA_other", n.pair2.session()))
	o.activate(t)
	n.pair1.origin.Close()
	awaitControl(t, n.pair1.done)
	awaitControl(t, a.disconnected)
	awaitControl(t, p.disconnected)
	awaitControl(t, a.session.stopped)
	awaitControl(t, p.session.stopped)
	if a.session.Live() || p.session.Live() || !h.session.Live() || !o.session.Live() {
		t.Fatal("link loss affected wrong transports")
	}
	if a.permissionsNow() != (MediaPermissions{}) || !o.permissionsNow().Camera {
		t.Fatal("link loss left stale publication or revoked healthy edge")
	}
	if snapshot := h.sync(t); !reflect.DeepEqual(snapshot.Roster, []string{"host", "other"}) {
		t.Fatalf("lost edge retained presence: %+v", snapshot)
	}
	if len(n.edge1.Inspect()) != 0 {
		t.Fatal("lost edge retained local transports")
	}
}

func TestLinkReplacementFencesLateReceiveCloseAndOldBridgeCredentials(t *testing.T) {
	n := newControlNetwork(t)
	claims := testClaims("guest", false, MediaPermissions{Microphone: true})
	g := observeControl(t, registerControl(t, n.edge1, claims, "PA_guest", n.pair1.session()))
	g.activate(t)
	o := observeControl(t, registerControl(t, n.edge2, testClaims("other", false, MediaPermissions{Camera: true}), "PA_other", n.pair2.session()))
	o.activate(t)
	submitControl(t, g.session, ControlRequest{Action: "set_hand", Raised: new(true)})
	o.event(t, "hand_changed")
	old := n.pair1
	fresh := newControlLinkPair(t, n.origin, n.edge1, "edge-1", testCommandB, testInstanceB)
	fresh.bootstrap(t)
	fresh.run(t)
	awaitControl(t, g.disconnected)
	old.origin.Close()
	old.edge.Close()
	if err := old.origin.Receive(wireFrame(t, &EdgeMessage{Payload: &EdgeMessage_Left{Left: &Ref{UserId: claims.User, SessionId: claims.Session, ParticipantSid: "PA_guest"}}})); err == nil {
		t.Fatal("replaced link accepted late Left")
	}
	if err := old.edge.Receive(wireFrame(t, &OriginMessage{Payload: &OriginMessage_Ended{Ended: &RoomEnded{}}})); err == nil {
		t.Fatal("replaced link accepted late Ended")
	}
	if _, err := n.edge1.Register(context.Background(), claims, "PA_oldclaim", old.session()); err == nil {
		t.Fatal("old bridge credential accepted")
	}
	resumed := observeControl(t, registerControl(t, n.edge1, claims, "PA_new", fresh.session()))
	if p := resumed.activate(t); p.Count != 2 || !p.Self.Hand || !reflect.DeepEqual(p.Roster, []string{"guest", "other"}) {
		t.Fatalf("new pair not initialized with complete state: %+v", p)
	}
	if p := o.sync(t); p.Count != 2 || !o.session.Live() {
		t.Fatal("pair replacement affected healthy edge")
	}
}

func TestLinkCloseTransportWaitsForFIFOJoinedThenLeftEcho(t *testing.T) {
	n := newControlNetwork(t)
	claims := testClaims("guest", false, MediaPermissions{Camera: true})
	held := make(chan []byte, 4)
	n.pair1.replaceWriter(false, func(frame []byte) error { held <- bytes.Clone(frame); return nil })
	s := registerControl(t, n.edge1, claims, "PA_old", n.pair1.session())
	observeControl(t, s)
	s.Activate()
	joined := linkFrame(t, held)
	var j EdgeMessage
	if err := proto.Unmarshal(joined, &j); err != nil || j.GetJoinedMember() == nil {
		t.Fatalf("ACTIVE must emit Joined: %v %+v", err, &j)
	}
	result := make(chan error, 1)
	go func() { result <- n.edge1.CloseTransport(context.Background(), claims.User, claims.Session, "PA_old") }()
	left := linkFrame(t, held)
	var l EdgeMessage
	if err := proto.Unmarshal(left, &l); err != nil || l.GetLeft() == nil || !proto.Equal(j.GetJoinedMember().Who, l.GetLeft()) {
		t.Fatalf("close did not queue exact Left after Joined: %v %+v", err, &l)
	}
	select {
	case err := <-result:
		t.Fatalf("empty root roster incorrectly proved cleanup: %v", err)
	default:
	}
	if err := n.pair1.origin.Receive(joined); err != nil {
		t.Fatal(err)
	}
	if err := n.pair1.origin.Receive(left); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("Left echo did not release close barrier")
	}
	n.pair1.replaceWriter(false, nil)
	claims.Session = "manual-new"
	fresh := observeControl(t, registerControl(t, n.edge1, claims, "PA_fresh", n.pair1.session()))
	if p := fresh.activate(t); p.Count != 1 {
		t.Fatalf("old FIFO events left ghost: %+v", p)
	}
}

func TestLinkLostBeforeLeftEchoCannotAcknowledgeTransportCleanup(t *testing.T) {
	n := newControlNetwork(t)
	c := testClaims("guest", false, MediaPermissions{Camera: true})
	held := make(chan []byte, 4)
	n.pair1.replaceWriter(false, func(frame []byte) error { held <- bytes.Clone(frame); return nil })
	s := registerControl(t, n.edge1, c, "PA_guest", n.pair1.session())
	o := observeControl(t, s)
	s.Activate()
	joined := linkFrame(t, held)
	if err := n.pair1.origin.Receive(joined); err != nil {
		t.Fatal(err)
	}
	o.waitPermissions(t, c.Defaults)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- n.edge1.CloseTransport(ctx, c.User, c.Session, "PA_guest") }()
	linkFrame(t, held)
	awaitControl(t, o.disconnected)
	n.pair1.close()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("lost Link incorrectly proved Root cleanup")
		}
	case <-time.After(4 * time.Second):
		t.Fatal("lost Link did not release close waiter")
	}
	replacement := newControlLinkPair(t, n.origin, n.edge1, "edge-1", testCommandB, testInstanceB)
	if err := n.edge1.CloseTransport(ctx, c.User, c.Session, "PA_guest"); err == nil {
		t.Fatal("replacement attachment alone incorrectly proved old Root cleanup")
	}
	replacement.bootstrap(t)
	if err := n.edge1.CloseTransport(ctx, c.User, c.Session, "PA_guest"); err != nil {
		t.Fatalf("authoritative replacement snapshot did not retire old close barrier: %v", err)
	}
	replacement.run(t)
	c.Session = "replacement-session"
	fresh := observeControl(t, registerControl(t, n.edge1, c, "PA_fresh", replacement.session()))
	if p := fresh.activate(t); p.Count != 1 {
		t.Fatalf("cleanup left phantom participant: %+v", p)
	}
}

func TestLinkCloseBeforeActiveNeverAnnouncesJoinOrRemovesNewSID(t *testing.T) {
	n := newControlNetwork(t)
	h := observeControl(t, registerControl(t, n.origin, testClaims("host", true, MediaPermissions{}), "PA_host", ""))
	h.activate(t)
	claims := testClaims("guest", false, MediaPermissions{})
	failed := registerControl(t, n.edge1, claims, "PA_failed", n.pair1.session())
	failed.Close()
	failed.Activate()
	if failed.Live() || failed.Attach(func(MediaPermissions) bool { return true }, func(ControlEvent) error { return nil }, func() {}) {
		t.Fatal("closed pre-ACTIVE transport revived")
	}
	fresh := observeControl(t, registerControl(t, n.edge1, claims, "PA_fresh", n.pair1.session()))
	fresh.activate(t)
	failed.Close()
	if event := h.next(t); event.Event != "participant_joined" || event.Participant == nil || event.Participant.SID != "PA_fresh" {
		t.Fatalf("pre-ACTIVE abort emitted presence: %+v", event)
	}
	if snapshot := h.sync(t); snapshot.Count != 2 || !fresh.session.Live() {
		t.Fatal("late pre-ACTIVE cleanup removed successor")
	}
}

func TestLinkWriterFailureClosesBothDirections(t *testing.T) {
	for _, fromOrigin := range []bool{true, false} {
		t.Run(fmt.Sprintf("origin-writer=%t", fromOrigin), func(t *testing.T) {
			n := newControlNetwork(t)
			g := observeControl(t, registerControl(t, n.edge1, testClaims("guest", false, MediaPermissions{Camera: true}), "PA_guest", n.pair1.session()))
			g.activate(t)
			n.pair1.replaceWriter(fromOrigin, func([]byte) error { return errors.New("transport write failed") })
			submitControl(t, g.session, ControlRequest{Action: "set_hand", Raised: new(true)})
			awaitControl(t, n.pair1.done)
			awaitControl(t, g.disconnected)
			if g.session.Live() || g.permissionsNow() != (MediaPermissions{}) {
				t.Fatal("writer failure retained publication")
			}
		})
	}
}

func TestLinkQueueOverflowFailsRatherThanDroppingTransitions(t *testing.T) {
	n := newControlNetwork(t)
	h := observeControl(t, registerControl(t, n.origin, testClaims("host", true, MediaPermissions{}), "PA_host", ""))
	h.activate(t)
	blocked := make(chan struct{})
	var once sync.Once
	n.pair1.replaceWriter(true, func([]byte) error {
		once.Do(func() { close(blocked) })
		<-n.pair1.done
		return errors.New("blocked transport stopped")
	})
	submitControl(t, h.session, ControlRequest{Action: "set_hand", Raised: new(true)})
	awaitControl(t, blocked)
	for i := range 130 {
		submitControl(t, h.session, ControlRequest{Action: "set_hand", Raised: new(i%2 != 0)})
		h.event(t, "hand_changed")
	}
	awaitControl(t, n.pair1.done)
	if !h.session.Live() {
		t.Fatal("slow link disconnected root-local human")
	}
}

func TestLinkBrowserDeliveryFailureDoesNotBreakHealthyRecipients(t *testing.T) {
	n := newControlNetwork(t)
	h := observeControl(t, registerControl(t, n.origin, testClaims("host", true, MediaPermissions{}), "PA_host", ""))
	h.activate(t)
	s := registerControl(t, n.edge1, testClaims("guest", false, MediaPermissions{}), "PA_guest", n.pair1.session())
	disconnected := make(chan struct{})
	var once sync.Once
	if !s.Attach(func(MediaPermissions) bool { return true }, func(ControlEvent) error { return errors.New("browser disconnected") }, func() { once.Do(func() { close(disconnected) }) }) {
		t.Fatal("attach failed")
	}
	s.Activate()
	s.Writable()
	submitControl(t, s, ControlRequest{Action: "sync"})
	awaitControl(t, disconnected)
	for h.event(t, "participant_left").User != "guest" {
	}
	healthy := observeControl(t, registerControl(t, n.edge1, testClaims("healthy", false, MediaPermissions{}), "PA_healthy", n.pair1.session()))
	if p := healthy.activate(t); p.Count != 2 {
		t.Fatalf("browser failure broke healthy link: %+v", p)
	}
}

func TestLinkBrowserQueueOverflowDisconnectsOnlySlowHuman(t *testing.T) {
	n := newControlNetwork(t)
	h := observeControl(t, registerControl(t, n.origin, testClaims("host", true, MediaPermissions{}), "PA_host", ""))
	h.activate(t)
	s := registerControl(t, n.edge1, testClaims("slow", false, MediaPermissions{}), "PA_slow", n.pair1.session())
	entered, release, disconnected := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var enterOnce, releaseOnce, disconnectOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	if !s.Attach(func(MediaPermissions) bool { return true }, func(ControlEvent) error { enterOnce.Do(func() { close(entered) }); <-release; return nil }, func() { disconnectOnce.Do(func() { close(disconnected) }) }) {
		t.Fatal("attach failed")
	}
	s.Activate()
	s.Writable()
	submitControl(t, s, ControlRequest{Action: "sync"})
	awaitControl(t, entered)
	for range 130 {
		submitControl(t, s, ControlRequest{Action: "sync"})
	}
	if s.Live() {
		t.Fatal("overflowed browser queue retained managed human")
	}
	releaseOnce.Do(func() { close(release) })
	awaitControl(t, disconnected)
	for h.event(t, "participant_left").User != "slow" {
	}
	if p := h.sync(t); p.Count != 1 || !h.session.Live() {
		t.Fatal("overflow disconnected healthy host")
	}
	healthy := observeControl(t, registerControl(t, n.edge1, testClaims("healthy", false, MediaPermissions{}), "PA_healthy", n.pair1.session()))
	healthy.activate(t)
}

func TestLinkLargeSnapshotsAreBoundedCompleteSortedAndPrivate(t *testing.T) {
	const count = 512
	r := controlRoom(t, "origin-1")
	var host, guest *controlObserver
	for i := range count {
		claims := testClaims(fmt.Sprintf("user-%03d", i), i == 0, MediaPermissions{})
		claims.DisplayName = strings.Repeat("😀", 64)
		o := observeControl(t, registerControl(t, r, claims, fmt.Sprintf("PA_user%03d", i), ""))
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
		if p.Count != count || len(p.Roster) != count || !sort.StringsAreSorted(p.Roster) || len(p.DisplayNames) != count {
			t.Fatalf("snapshot truncated/unsorted: count=%d roster=%d names=%d", p.Count, len(p.Roster), len(p.DisplayNames))
		}
		for i, user := range p.Roster {
			if user != fmt.Sprintf("user-%03d", i) || p.DisplayNames[user] != strings.Repeat("😀", 64) {
				t.Fatalf("lost or duplicated member/name: %s", user)
			}
		}
		if o == host && (p.Participants == nil || len(*p.Participants) != count-1) {
			t.Fatal("host lost administrative participants")
		}
		if o == guest && p.Participants != nil {
			t.Fatal("guest snapshot leaked administrative rights")
		}
	}
	edge := controlRoom(t, "edge-1")
	pair := newControlLinkPair(t, r, edge, "edge-1", testCommandA, testInstanceA)
	total, parts := 0, 0
	for {
		frame, message := originFrame(t, pair.toEdge)
		s := message.GetSnapshot()
		if s == nil || len(frame) > 16*1024 || len(s.Participants) > 16 {
			t.Fatalf("unbounded bridge snapshot: bytes=%d message=%+v", len(frame), message)
		}
		for i, member := range s.Participants {
			if member.Who.UserId != fmt.Sprintf("user-%03d", total+i) || member.DisplayName != strings.Repeat("😀", 64) || member.Who.SessionId != "session-"+member.Who.UserId {
				t.Fatalf("bridge snapshot lost sorted member/name/session: %+v", member)
			}
		}
		total += len(s.Participants)
		parts++
		if err := pair.edge.Receive(frame); err != nil {
			t.Fatal(err)
		}
		if !s.More {
			break
		}
	}
	if total != count || parts < 32 {
		t.Fatalf("incomplete chunked snapshot: total=%d parts=%d", total, parts)
	}
	if err := pair.origin.Receive(linkFrame(t, pair.toOrigin)); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Register(context.Background(), testClaims("local-overflow", false, MediaPermissions{}), "PA_localoverflow", ""); err == nil {
		t.Fatal("513th local registration bypassed transport cap")
	}
	pair.run(t)
	overflow := observeControl(t, registerControl(t, edge, testClaims("overflow", false, MediaPermissions{Camera: true}), "PA_overflow", pair.session()))
	overflow.session.Activate()
	awaitControl(t, overflow.disconnected)
	if p := host.sync(t); p.Count != count {
		t.Fatal("513th participant displaced an admitted member")
	}
	if overflow.permissionsNow() != (MediaPermissions{}) {
		t.Fatal("overflow participant obtained publication")
	}
}

func TestLinkApplyFailureBreaksEdgeButOriginFailureIsLocal(t *testing.T) {
	for _, onEdge := range []bool{true, false} {
		t.Run(fmt.Sprintf("edge=%t", onEdge), func(t *testing.T) {
			n := newControlNetwork(t)
			h := observeControl(t, registerControl(t, n.origin, testClaims("host", true, MediaPermissions{}), "PA_host", ""))
			h.activate(t)
			o := observeControl(t, registerControl(t, n.edge2, testClaims("other", false, MediaPermissions{}), "PA_other", n.pair2.session()))
			o.activate(t)
			room, pair := n.origin, ""
			if onEdge {
				room, pair = n.edge1, n.pair1.session()
			}
			g := registerControl(t, room, testClaims("guest", false, MediaPermissions{}), "PA_guest", pair)
			disconnected := make(chan struct{})
			var once sync.Once
			if !g.Attach(func(p MediaPermissions) bool { return !p.Camera }, func(ControlEvent) error { return nil }, func() { once.Do(func() { close(disconnected) }) }) {
				t.Fatal("attach failed")
			}
			g.Activate()
			g.Writable()
			for h.event(t, "participant_joined").User != "guest" {
			}
			submitControl(t, h.session, ControlRequest{Action: "set_permission", User: "guest", SID: "PA_guest", Source: "camera", Allowed: new(true)})
			awaitControl(t, disconnected)
			if onEdge {
				awaitControl(t, n.pair1.done)
			} else {
				healthy := observeControl(t, registerControl(t, n.edge1, testClaims("healthy", false, MediaPermissions{}), "PA_healthy", n.pair1.session()))
				healthy.activate(t)
			}
			if !h.session.Live() || !o.session.Live() || g.Live() {
				t.Fatal("apply failure affected wrong transports")
			}
		})
	}
}

func TestLinkEndCancelsPreActiveAndRemainsTerminalAcrossReplacement(t *testing.T) {
	n := newControlNetwork(t)
	h := observeControl(t, registerControl(t, n.origin, testClaims("host", true, MediaPermissions{}), "PA_host", ""))
	h.activate(t)
	g := observeControl(t, registerControl(t, n.edge1, testClaims("guest", false, MediaPermissions{Camera: true}), "PA_guest", n.pair1.session()))
	g.activate(t)
	pending := registerControl(t, n.edge1, testClaims("pending", false, MediaPermissions{}), "PA_pending", n.pair1.session())
	if err := n.origin.End(context.Background()); err != nil {
		t.Fatal(err)
	}
	g.event(t, "room_ended")
	g.waitPermissions(t, MediaPermissions{})
	if err := n.edge1.End(context.Background()); err != nil {
		t.Fatal(err)
	}
	pending.Activate()
	if _, err := n.edge1.Register(context.Background(), testClaims("late", false, MediaPermissions{}), "PA_late", n.pair1.session()); err == nil {
		t.Fatal("ended edge accepted late registration")
	}
	n.pair1.close()
	if link, err := n.origin.AttachLink("origin-1", "edge-1", testCommandB, testInstanceB, func([]byte) error { return nil }, func() {}); err == nil {
		link.Close()
		t.Fatal("ended root accepted replacement Link")
	}
	if _, err := n.origin.Register(context.Background(), testClaims("late", false, MediaPermissions{}), "PA_late", ""); err == nil {
		t.Fatal("ended root accepted registration")
	}
}
