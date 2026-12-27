package audio

import (
	"bytes"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/rtp"
)

type routerOutput struct {
	index  int
	packet rtp.Packet
}

// A manually ticked room makes ranking and expiry tests independent of sleeps.
// Listener workers and source packet queues are the production implementations.
func routerTestRoom(t *testing.T) *Room {
	t.Helper()
	r := &Room{
		sources: make(map[*Source]struct{}), listeners: make(map[*Listener]struct{}),
		current: make(map[string]sourceChoice), next: make(map[string]sourceChoice),
		done: make(chan struct{}), wake: make(chan struct{}, 1),
	}
	t.Cleanup(r.Close)
	return r
}

func routerTick(r *Room, now time.Time) {
	r.mu.Lock()
	r.rebuildLocked(now)
	r.mu.Unlock()
}

func routerPacket(sequence uint16, ssrc uint32, tag byte) *rtp.Packet {
	return &rtp.Packet{
		Header:  rtp.Header{Version: 2, PayloadType: 111, SequenceNumber: sequence, Timestamp: uint32(sequence) * 960, SSRC: ssrc},
		Payload: []byte{0xf8, 0x80, tag, 2, 3},
	}
}

func routerCapture(output chan<- routerOutput) func(int, *rtp.Packet) {
	return func(index int, packet *rtp.Packet) {
		output <- routerOutput{index: index, packet: *packet.Clone()}
	}
}

func routerReceive(t *testing.T, output <-chan routerOutput) routerOutput {
	t.Helper()
	select {
	case packet := <-output:
		return packet
	case <-time.After(2 * time.Second):
		t.Fatal("no routed RTP packet")
		return routerOutput{}
	}
}

func routerGrant(t *testing.T, l *Listener) {
	t.Helper()
	now := time.Now()
	if !l.Grant(now.Add(-time.Second), now.Add(14*time.Second)) {
		t.Fatal("grant rejected")
	}
}

func routerEnableAll(l *Listener) {
	for i := range slotCount {
		l.Enable(i, true)
	}
}

func routerAwaitMap(t *testing.T, maps <-chan [slotCount]string, wanted [slotCount]string) {
	t.Helper()
	timeout := time.NewTimer(2 * time.Second)
	defer timeout.Stop()
	for {
		select {
		case got := <-maps:
			if got == wanted {
				return
			}
		case <-timeout.C:
			t.Fatalf("no map %v", wanted)
		}
	}
}

func TestRouterUsesPacketAudioLevelForLocalAndBridgeSources(t *testing.T) {
	for _, tc := range []struct {
		name  string
		local bool
	}{
		{name: "local", local: true},
		{name: "bridge", local: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := routerTestRoom(t)
			output := make(chan routerOutput, 4)
			maps := make(chan [slotCount]string, 16)
			listener := r.AddListener("listener", routerCapture(output), func(users [slotCount]string) { maps <- users })
			routerGrant(t, listener)
			routerEnableAll(listener)

			source := r.AddSource("speaker", tc.local, nil)
			quiet := routerPacket(1, 1, 'q')
			if err := quiet.SetExtension(4, []byte{127 | 0x80}); err != nil {
				t.Fatal(err)
			}
			source.Push(quiet, 4)

			// A silent extension with an unnegotiated ID must not suppress
			// the Opus fallback, for either a local or a bridge source.
			for _, user := range []string{"a", "b", "c", "d", "e"} {
				fallback := r.AddSource(user, tc.local, nil)
				fallback.Push(quiet, 5)
			}
			routerTick(r, time.Now())
			routerAwaitMap(t, maps, [slotCount]string{"a", "b", "c", "d", "e"})

			active := routerPacket(2, 1, 'a')
			if err := active.SetExtension(4, []byte{12}); err != nil {
				t.Fatal(err)
			}
			source.Push(active, 4)
			routerTick(r, time.Now())
			routerAwaitMap(t, maps, [slotCount]string{"a", "b", "c", "d", "speaker"})

			active.SequenceNumber++
			active.Timestamp += 960
			source.Push(active, 4)
			if got := routerReceive(t, output); got.index != slotCount-1 || got.packet.Payload[2] != 'a' {
				t.Fatalf("active packet was not routed to the speaker slot: %+v", got)
			}
		})
	}
}

func TestRouterIngressDuringRankingRetainsSlot(t *testing.T) {
	r := routerTestRoom(t)
	out := make(chan routerOutput, 1)
	l := r.AddListener("listener", routerCapture(out), nil)
	routerGrant(t, l)
	l.Enable(0, true)
	src := r.AddSource("alice", true, nil)
	tick := time.Now().Add(-time.Millisecond)
	src.Push(routerPacket(1, 123, 1), 0)
	routerTick(r, tick)
	src.Push(routerPacket(2, 123, 2), 0)
	if got := routerReceive(t, out); got.index != 0 || got.packet.Payload[2] != 2 {
		t.Fatal("fresh microphone displaced at the tick boundary")
	}
}

func TestRouterSixAuthorsSelfExclusionDisabledAndSlotStability(t *testing.T) {
	r := routerTestRoom(t)
	output := make(chan routerOutput, 64)
	maps := make(chan [slotCount]string, 64)
	l := r.AddListener("a", routerCapture(output), func(users [slotCount]string) { maps <- users })
	routerGrant(t, l)
	var sources [6]*Source
	for i := range sources {
		sources[i] = r.AddSource(string(rune('a'+i)), true, nil)
		sources[i].Push(routerPacket(1, uint32(i+1), byte('a'+i)), 0)
	}
	routerTick(r, time.Now())
	wanted := [slotCount]string{"b", "c", "d", "e", "f"}
	routerAwaitMap(t, maps, wanted)
	for i, source := range sources {
		source.Push(routerPacket(2, uint32(i+1), byte('a'+i)), 0)
	}
	if len(output) != 0 {
		t.Fatal("disabled slots forwarded audio")
	}
	routerEnableAll(l)
	for i, source := range sources {
		source.Push(routerPacket(3, uint32(i+1), byte('a'+i)), 0)
	}
	for range slotCount {
		got := routerReceive(t, output)
		if got.packet.Payload[2] != wanted[got.index][0] {
			t.Fatalf("packet in slot %d is %q, map is %v", got.index, got.packet.Payload, wanted)
		}
		if got.packet.SSRC != 0 || got.packet.Extension || len(got.packet.CSRC) != 0 {
			t.Fatal("input transport identifiers escaped the router")
		}
	}
	// Reversing rank inside the chosen set must not move any output track.
	r.mu.Lock()
	for i, source := range sources {
		source.mu.Lock()
		source.levels.voices[source.user].score = float64(70 + 8*i)
		source.mu.Unlock()
	}
	r.rebuildLocked(time.Now())
	r.mu.Unlock()
	if got := l.view.Load().users; got != wanted {
		t.Fatalf("rank moved slots: %v", got)
	}
	l.Refresh()
	routerAwaitMap(t, maps, wanted)
}

func TestRouterPermissionsUseReserveBeyondSixAndRecheckBeforeWrite(t *testing.T) {
	r := routerTestRoom(t)
	output := make(chan routerOutput, 64)
	l := r.AddListener("listener", routerCapture(output), nil)
	routerGrant(t, l)
	routerEnableAll(l)
	var denied atomic.Bool
	var sources [10]*Source
	for i := range sources {
		i := i
		sources[i] = r.AddSource(string(rune('a'+i)), true, func(string) bool { return i >= 4 && !denied.Load() })
		sources[i].Push(routerPacket(1, uint32(i+1), byte('a'+i)), 0)
	}
	routerTick(r, time.Now())
	wanted := [slotCount]string{"e", "f", "g", "h", "i"}
	if got := l.view.Load().users; got != wanted {
		t.Fatalf("restricted ranking did not reach reserve: %v", got)
	}
	for i, source := range sources {
		source.Push(routerPacket(2, uint32(i+1), byte('a'+i)), 0)
	}
	for range slotCount {
		got := routerReceive(t, output)
		if got.packet.Payload[2] != wanted[got.index][0] {
			t.Fatalf("unauthorized or incorrect payload: %v", got.packet.Payload)
		}
	}
	denied.Store(true)
	// Deliberately do not announce the change: the final send guard is mandatory.
	for i, source := range sources {
		source.Push(routerPacket(3, uint32(i+1), byte('a'+i)), 0)
	}
	// A sentinel on another allowed source establishes that all preceding queue
	// entries have been consumed; no timing-based assertion of silence is needed.
	sentinel := r.AddSource("sentinel", true, nil)
	sentinel.Push(routerPacket(1, 100, 's'), 0)
	r.PermissionsChanged()
	sentinel.Push(routerPacket(2, 100, 's'), 0)
	got := routerReceive(t, output)
	if got.packet.Payload[2] != 's' {
		t.Fatalf("revoked audio was sent: %v", got.packet.Payload)
	}
	if users := l.view.Load().users; users != [slotCount]string{"sentinel"} {
		t.Fatalf("permission change left old labels: %v", users)
	}
}

func TestRouterDuplicatesPreferLocalAndRetireReplacedPublication(t *testing.T) {
	r := routerTestRoom(t)
	output := make(chan routerOutput, 32)
	l := r.AddListener("listener", routerCapture(output), nil)
	routerGrant(t, l)
	routerEnableAll(l)
	bridge := r.AddSource("author", false, nil)
	bridge.Push(routerPacket(1, 10, 'b'), 0)
	local := r.AddSource("author", true, nil)
	local.Push(routerPacket(1, 10, 'l'), 0)
	routerTick(r, time.Now())
	bridge.Push(routerPacket(2, 10, 'b'), 0)
	local.Push(routerPacket(2, 10, 'l'), 0)
	if got := routerReceive(t, output); got.packet.Payload[2] != 'l' {
		t.Fatalf("bridge duplicate won over local: %v", got.packet.Payload)
	}
	// A new publication may reuse SSRC and restart sequence numbers. It has a
	// distinct timeline identity; the old publication cannot return afterwards.
	replacement := r.AddSource("author", true, nil)
	replacement.Push(routerPacket(1, 10, 'n'), 0)
	routerTick(r, time.Now())
	local.Push(routerPacket(3, 10, 'l'), 0)
	replacement.Push(routerPacket(2, 10, 'n'), 0)
	if got := routerReceive(t, output); got.packet.Payload[2] != 'n' {
		t.Fatalf("replaced publication returned: %v", got.packet.Payload)
	}
	replacement.Close()
	local.Push(routerPacket(4, 10, 'l'), 0)
	bridge.Push(routerPacket(3, 10, 'b'), 0)
	if got := routerReceive(t, output); got.packet.Payload[2] != 'b' {
		t.Fatalf("duplicate fallback used retired local source: %v", got.packet.Payload)
	}
}

func TestRouterSlowReceiverBoundedQueueDoesNotBlockRTPOrOtherListeners(t *testing.T) {
	r := routerTestRoom(t)
	blocked := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	slow := r.AddListener("slow", func(int, *rtp.Packet) {
		select {
		case <-blocked:
		default:
			close(blocked)
		}
		<-release
	}, nil)
	fastPackets := make(chan routerOutput, 512)
	fast := r.AddListener("fast", routerCapture(fastPackets), nil)
	for _, l := range []*Listener{slow, fast} {
		routerGrant(t, l)
		routerEnableAll(l)
	}
	source := r.AddSource("author", true, nil)
	source.Push(routerPacket(1, 1, 'a'), 0)
	routerTick(r, time.Now())
	source.Push(routerPacket(2, 1, 'a'), 0)
	select {
	case <-blocked:
	case <-time.After(2 * time.Second):
		t.Fatal("slow callback did not start")
	}
	routerReceive(t, fastPackets)
	finished := make(chan struct{})
	go func() {
		for sequence := uint16(3); sequence < 200; sequence++ {
			source.Push(routerPacket(sequence, 1, 'a'), 0)
		}
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("RTP waited for a slow receiver")
	}
	if len(slow.queue) != packetQueue || slow.Dropped() != uint64(197-packetQueue) {
		t.Fatalf("queue=%d dropped=%d, want queue=%d dropped=%d", len(slow.queue), slow.Dropped(), packetQueue, 197-packetQueue)
	}
	if got := routerReceive(t, fastPackets); got.packet.Payload[2] != 'a' {
		t.Fatal("fast listener did not receive the source")
	}
	// Close must not wait for an uncooperative transport callback, either.
	closed := make(chan struct{})
	go func() { slow.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Close waited for write")
	}
	once.Do(func() { close(release) })
}

func TestRouterOwnsBorrowedPayloadAndInvalidatesQueuedGenerations(t *testing.T) {
	r := routerTestRoom(t)
	output := make(chan routerOutput, 64)
	entered := make(chan struct{})
	release := make(chan struct{})
	var first atomic.Bool
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	l := r.AddListener("listener", func(index int, packet *rtp.Packet) {
		if first.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
		routerCapture(output)(index, packet)
	}, nil)
	routerGrant(t, l)
	routerEnableAll(l)
	source := r.AddSource("author", true, nil)
	source.Push(routerPacket(1, 1, 'a'), 0)
	routerTick(r, time.Now())
	borrowed := routerPacket(2, 1, 'a')
	source.Push(borrowed, 0)
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("write did not start")
	}
	borrowed.Payload[2] = 'x'
	source.Push(routerPacket(3, 1, 'o'), 0)
	// Disable/re-enable cannot revive a packet queued under the old generation.
	l.Enable(0, false)
	l.Enable(0, true)
	source.Push(routerPacket(4, 1, 'n'), 0)
	once.Do(func() { close(release) })
	if got := routerReceive(t, output); got.packet.Payload[2] != 'a' {
		t.Fatalf("borrowed payload changed after Push: %v", got.packet.Payload)
	}
	if got := routerReceive(t, output); got.packet.Payload[2] != 'n' {
		t.Fatalf("old queued generation escaped: %v", got.packet.Payload)
	}
}

func TestRouterMapCallbackCannotBlockRTP(t *testing.T) {
	r := routerTestRoom(t)
	mapsEntered := make(chan struct{})
	release := make(chan struct{})
	var first atomic.Bool
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	output := make(chan routerOutput, 8)
	l := r.AddListener("listener", routerCapture(output), func([slotCount]string) {
		if first.CompareAndSwap(false, true) {
			close(mapsEntered)
			<-release
		}
	})
	routerGrant(t, l)
	routerEnableAll(l)
	select {
	case <-mapsEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("map callback did not start")
	}
	source := r.AddSource("author", true, nil)
	source.Push(routerPacket(1, 1, 'a'), 0)
	routerTick(r, time.Now())
	source.Push(routerPacket(2, 1, 'a'), 0)
	if got := routerReceive(t, output); got.packet.Payload[2] != 'a' {
		t.Fatal("map callback blocked RTP")
	}
	once.Do(func() { close(release) })
}

// Direct delivery below uses a fixed clock for packet timestamps and injects
// queue metadata, but asserts the actual output RTP headers and bytes.
func routerDirectListener(t *testing.T) (*Room, *Listener, chan routerOutput) {
	t.Helper()
	r := routerTestRoom(t)
	output := make(chan routerOutput, 32)
	l := &Listener{room: r, self: "listener", write: routerCapture(output)}
	l.view.Store(&listenerView{active: true, expires: time.Now().Add(time.Hour), enabled: [slotCount]bool{true}})
	return r, l, output
}

func routerDeliver(l *Listener, source *Source, packet *rtp.Packet, at time.Time, generation uint64) {
	buffer := &packetBuffer{packet: *packet}
	l.deliver(queuedPacket{buffer: buffer, source: source, epoch: source.epoch.Load(), index: 0, generation: generation, at: at})
}

func routerSetSlot(l *Listener, source *Source, generation uint64) {
	next := *l.view.Load()
	next.users[0], next.sources[0], next.generations[0] = source.user, source, generation
	l.view.Store(&next)
}

func TestRouterTimelineSpeakerReturnLossDTXWrapAndSSRCReplacement(t *testing.T) {
	r, l, output := routerDirectListener(t)
	a := r.AddSource("a", true, nil)
	b := r.AddSource("b", true, nil)
	at := time.Now()
	routerSetSlot(l, a, 1)
	first := routerPacket(65534, 1, 'a')
	first.Timestamp = 0xfffff000
	if err := first.SetExtension(3, []byte{17}); err != nil {
		t.Fatal(err)
	}
	routerDeliver(l, a, first, at, 1)
	got1 := routerReceive(t, output).packet
	second := routerPacket(0, 1, 'a')
	second.Timestamp = first.Timestamp + uint32(1920)
	routerDeliver(l, a, second, at.Add(20*time.Millisecond), 1)
	got2 := routerReceive(t, output).packet
	if got2.SequenceNumber-got1.SequenceNumber != 2 || got2.Timestamp-got1.Timestamp != 1920 {
		t.Fatalf("source wrap/loss not preserved: %v -> %v", got1.Header, got2.Header)
	}
	if got1.Extension || got1.SSRC != 0 || !bytes.Equal(got1.Payload, first.Payload) {
		t.Fatal("rewrite retained transport state or changed Opus")
	}
	routerSetSlot(l, b, 2)
	routerDeliver(l, a, routerPacket(1, 1, 'x'), at.Add(30*time.Millisecond), 1)
	routerDeliver(l, b, routerPacket(10, 2, 'b'), at.Add(40*time.Millisecond), 2)
	got3 := routerReceive(t, output).packet
	if got3.Payload[2] != 'b' || got3.SequenceNumber != got2.SequenceNumber+1 || got3.Timestamp-got2.Timestamp != 960 {
		t.Fatalf("speaker splice failed: %v", got3)
	}
	routerSetSlot(l, a, 3)
	// Replay from A's old epoch is rejected even after A -> B -> A.
	routerDeliver(l, a, second, at.Add(50*time.Millisecond), 3)
	third := routerPacket(1, 1, 'a')
	third.Timestamp = second.Timestamp + 960
	routerDeliver(l, a, third, at.Add(60*time.Millisecond), 3)
	got4 := routerReceive(t, output).packet
	if got4.Payload[2] != 'a' || got4.SequenceNumber != got3.SequenceNumber+1 {
		t.Fatalf("speaker return replayed old packet: %v", got4)
	}
	// DTX retains its encoded bytes and clock discontinuity.
	dtx := routerPacket(4, 1, 'd')
	dtx.Timestamp = third.Timestamp + 4800
	dtx.Payload = []byte{0xf8, 0xff, 0xfe}
	routerDeliver(l, a, dtx, at.Add(65*time.Millisecond), 3)
	got5 := routerReceive(t, output).packet
	if got5.SequenceNumber-got4.SequenceNumber != 3 || got5.Timestamp-got4.Timestamp != 4800 || !bytes.Equal(got5.Payload, dtx.Payload) {
		t.Fatal("DTX/source loss was collapsed")
	}
	routerDeliver(l, a, routerPacket(1, 9, 'n'), at.Add(70*time.Millisecond), 3)
	got6 := routerReceive(t, output).packet
	routerDeliver(l, a, routerPacket(5, 1, 'x'), at.Add(75*time.Millisecond), 3)
	routerDeliver(l, a, routerPacket(2, 9, 'n'), at.Add(80*time.Millisecond), 3)
	got7 := routerReceive(t, output).packet
	if got6.Payload[2] != 'n' || got7.Payload[2] != 'n' || got7.SequenceNumber != got6.SequenceNumber+1 {
		t.Fatal("retired SSRC returned to output")
	}
}

func TestRouterQueueTTLGrantExpiryMuteCloseAndRightsDropActualPackets(t *testing.T) {
	r, l, output := routerDirectListener(t)
	var allowed atomic.Bool
	allowed.Store(true)
	source := r.AddSource("author", true, func(string) bool { return allowed.Load() })
	routerSetSlot(l, source, 1)
	now := time.Now()
	routerDeliver(l, source, routerPacket(1, 1, 't'), now.Add(-packetTTL-time.Millisecond), 1)
	allowed.Store(false)
	routerDeliver(l, source, routerPacket(2, 1, 'r'), now, 1)
	allowed.Store(true)
	view := *l.view.Load()
	view.expires = now.Add(-time.Millisecond)
	l.view.Store(&view)
	routerDeliver(l, source, routerPacket(3, 1, 'e'), now, 1)
	view.expires = now.Add(time.Second)
	l.view.Store(&view)
	source.Mute(true)
	routerDeliver(l, source, routerPacket(4, 1, 'm'), now, 1)
	source.Mute(false)
	routerDeliver(l, source, routerPacket(5, 1, 'v'), now, 1)
	if got := routerReceive(t, output); got.packet.Payload[2] != 'v' {
		t.Fatalf("stale/expired/revoked/muted packet escaped: %v", got.packet.Payload)
	}
	source.Close()
	routerDeliver(l, source, routerPacket(6, 1, 'c'), now, 1)
	other := r.AddSource("other", true, nil)
	routerSetSlot(l, other, 2)
	routerDeliver(l, other, routerPacket(1, 2, 'n'), now.Add(time.Millisecond), 2)
	if got := routerReceive(t, output); got.packet.Payload[2] != 'n' {
		t.Fatal("closed source forwarded audio")
	}
}

func TestRouterGrantReplayOrderingAndExpiredRenewalGeneration(t *testing.T) {
	r := routerTestRoom(t)
	l := r.AddListener("listener", nil, nil)
	now := time.Now()
	issued, expires := now.Add(-2*time.Second), now.Add(13*time.Second)
	if !l.Grant(issued, expires) || !l.Grant(issued, expires) {
		t.Fatal("live grant or idempotent retry rejected")
	}
	for _, interval := range [][2]time.Time{
		{issued, expires.Add(time.Second)},
		{issued.Add(-time.Second), expires},
		{now.Add(time.Second), expires},
		{now.Add(-time.Second), now.Add(15 * time.Second)},
		{now.Add(-time.Second), now.Add(-time.Millisecond)},
		{time.Time{}, expires},
	} {
		if l.Grant(interval[0], interval[1]) {
			t.Fatalf("invalid/replayed grant accepted: %v", interval)
		}
	}
	if !l.Grant(issued.Add(time.Second), expires.Add(time.Second)) {
		t.Fatal("newer grant rejected")
	}
	// Advance just the room's authorization clock without sleeping.
	routerTick(r, expires.Add(2*time.Second))
	if l.view.Load().active {
		t.Fatal("grant expiry did not disable outputs")
	}
	if l.Grant(issued, expires) {
		t.Fatal("old grant revived expired authorization")
	}
	// Model an expiry occurring between ticks. Renewal must invalidate work
	// queued before the expired authorization even if the slot stays occupied.
	r.mu.Lock()
	l.expires = now.Add(-time.Millisecond)
	old := *l.view.Load()
	old.active = true
	old.expires = l.expires
	l.view.Store(&old)
	r.mu.Unlock()
	if !l.Grant(now, now.Add(15*time.Second)) {
		t.Fatal("live renewal after expiration rejected")
	}
	if got := l.view.Load().generations[0]; got <= old.generations[0] {
		t.Fatal("renewal revived an expired generation")
	}
	l.Close()
	if l.Grant(now, now.Add(time.Second)) {
		t.Fatal("closed listener accepted grant")
	}
}

func TestRouterTickerEvictsWithoutNewPacketsAndClosedRoomStaysClosed(t *testing.T) {
	r := NewRoom()
	t.Cleanup(r.Close)
	maps := make(chan [slotCount]string, 64)
	l := r.AddListener("listener", nil, func(users [slotCount]string) { maps <- users })
	routerGrant(t, l)
	source := r.AddSource("author", true, nil)
	source.Push(routerPacket(1, 1, 'a'), 0)
	routerAwaitMap(t, maps, [slotCount]string{"author"})
	routerAwaitMap(t, maps, [slotCount]string{})
	r.Close()
	r.Close()
	if l.Grant(time.Now().Add(-time.Second), time.Now().Add(time.Second)) {
		t.Fatal("closed room accepted grant")
	}
	late := r.AddSource("late", true, nil)
	late.Push(routerPacket(1, 1, 'x'), 0)
	late.Close()
	lateListener := r.AddListener("late", nil, nil)
	lateListener.Refresh()
	lateListener.Enable(0, true)
	lateListener.Close()
}
