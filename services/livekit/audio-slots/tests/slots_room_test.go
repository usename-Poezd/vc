package rtc

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/protocol/livekit"
)

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v, ok := <-ch:
		require.True(t, ok, "delivery channel closed")
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("no delivery")
		var zero T
		return zero
	}
}

func empty[T any](t *testing.T, ch <-chan T) {
	t.Helper()
	select {
	case v := <-ch:
		t.Fatalf("unexpected delivery: %+v", v)
	default:
	}
}

// Use the real room constructor for metadata and event-loop integration.
// Seed synthetic inputs before a separate event loop starts in tests that
// exercise routing without SFU receivers. No test writes actor-owned maps
// after its loop starts.
func testRoom(t *testing.T, authors ...string) *room {
	t.Helper()
	previous := slotsEnabled
	EnableAudioSlots()
	r := newRoom(&Room{protoRoom: &livekit.Room{Name: "room"}})
	slotsEnabled = previous
	require.NotNil(t, r)
	if len(authors) != 0 {
		r.Close()
		seeded := selectionRoom()
		seeded.publisher = r.publisher
		seeded.events = make(chan roomEvent)
		seeded.done = make(chan struct{})
		for _, author := range authors {
			selectionInput(seeded, author)
		}
		r = seeded
		go r.run()
	}
	t.Cleanup(r.Close)
	return r
}

func testInput(r *room, author string) *input { return r.inputs[author] }

// Synthetic packet driver for routing-only tests. The SFU integration tests
// separately exercise the actual AudioTap installed by evPublish.
func pushSynthetic(r *room, in *input, pkt *buffer.ExtPacket, levelID uint8) {
	if duration, ok := in.accept(pkt, levelID); ok {
		for _, out := range (*r.routing.Load())[in] {
			out.forward(pkt, duration)
		}
	}
}

func waitRoutes(t *testing.T, r *room, inputs ...*input) {
	t.Helper()
	require.Eventually(t, func() bool {
		routing := *r.routing.Load()
		for _, in := range inputs {
			if len(routing[in]) == 0 {
				return false
			}
		}
		return true
	}, time.Second, time.Millisecond)
}

func bindSlot(t *testing.T, out *output, ssrc webrtc.SSRC, packets chan<- rtp.Packet) {
	t.Helper()
	ctx := slotCapture{ssrc: ssrc, out: packets}
	_, err := out.Bind(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, out.Unbind(ctx)) })
}

func testPacket(stream, seq uint64, tag byte) *buffer.ExtPacket {
	return &buffer.ExtPacket{
		Arrival: time.Now().UnixNano(), StreamGeneration: stream, ExtSequenceNumber: seq, ExtTimestamp: seq * 960,
		Packet: &rtp.Packet{
			Header:  rtp.Header{Version: 2, PayloadType: 111, SequenceNumber: uint16(seq), Timestamp: uint32(seq * 960), SSRC: 42},
			Payload: []byte{0xf8, 1, 2, tag},
		},
	}
}

// Exercise the real event loop with deterministic time and a blocked Pion
// write. The active fanout retains its snapshot across leave and room close.
func TestRouterPublishesBeforeMapAndFinishesOldFanout(t *testing.T) {
	{
		r := testRoom(t, "alice")
		in := testInput(r, "alice")
		one, two := selectionListener("one"), selectionListener("two")
		one.state.Store(livekit.ParticipantInfo_ACTIVE)
		first, second := make(chan rtp.Packet, 2), make(chan rtp.Packet, 2)
		entered, release := make(chan rtp.Packet, 1), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		a, b := newTestOutput(t, "first"), newTestOutput(t, "second")
		_, err := a.Bind(slotWriteProbe{slotCapture: slotCapture{ssrc: 100, out: first}, entered: entered, release: release})
		require.NoError(t, err)
		bindSlot(t, b, 101, second)
		var out1, out2 [slotCount]*output
		out1[0], out2[0] = a, b
		require.True(t, r.send(roomEvent{kind: evJoin, participant: one, outputs: out1}))
		require.True(t, r.send(roomEvent{kind: evJoin, participant: two, outputs: out2}))
		pushSynthetic(r, in, testPacket(1, 1, 'a'), 0)
		one.reliableDataInfo.joiningMessageLock.Lock()
		unlock := sync.OnceFunc(one.reliableDataInfo.joiningMessageLock.Unlock)
		defer unlock()
		waitRoutes(t, r, in)
		old := r.routing.Load()
		require.Len(t, (*old)[in], 2)
		// The routing snapshot is already published while map readiness is blocked.
		unlock()
		done := make(chan struct{})
		go func() { pushSynthetic(r, in, testPacket(1, 2, 'b'), 0); close(done) }()
		receive(t, entered)
		require.True(t, r.send(roomEvent{kind: evLeave, participant: one}))
		r.Close()
		require.Empty(t, *r.routing.Load())
		require.Len(t, (*old)[in], 2)
		pushSynthetic(r, in, testPacket(1, 3, 'c'), 0)
		unblock()
		<-done
		require.Equal(t, byte('b'), receive(t, first).Payload[3])
		require.Equal(t, byte('b'), receive(t, second).Payload[3])
		empty(t, first)
		empty(t, second)
	}
}

func TestRouterTickerEvictsAndCloses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := testRoom(t, "author")
		in := testInput(r, "author")
		p := selectionListener("listener")
		var outs [slotCount]*output
		outs[0] = &output{}
		require.True(t, r.send(roomEvent{kind: evJoin, participant: p, outputs: outs}))
		_, ok := in.accept(testPacket(1, 1, 'a'), 0)
		require.True(t, ok)
		time.Sleep(routeInterval)
		synctest.Wait()
		require.Equal(t, []*output{outs[0]}, (*r.routing.Load())[in])
		time.Sleep(speechHold - routeInterval)
		synctest.Wait()
		require.Empty(t, *r.routing.Load())
		r.Close()
		require.False(t, r.send(roomEvent{kind: evSendMap, participant: p}))
		require.Empty(t, r.inputs)
		require.Empty(t, r.outputs)
		require.Empty(t, *r.routing.Load())
	})
}

func TestRouterCloseCompletesAcceptedEvent(t *testing.T) {
	r := testRoom(t)
	p := selectionListener("listener")
	require.True(t, r.send(roomEvent{kind: evJoin, participant: p}))
	p.state.Store(livekit.ParticipantInfo_ACTIVE)
	p.reliableDataInfo.joiningMessageLock.Lock()
	unlock := sync.OnceFunc(p.reliableDataInfo.joiningMessageLock.Unlock)
	defer unlock()
	// The unbuffered send establishes that the real event loop accepted it.
	applied := make(chan struct{})
	r.events <- roomEvent{kind: evSendMap, participant: p, done: applied}
	closed := make(chan bool, 2)
	for range 2 {
		go func() { r.Close(); closed <- true }()
	}
	empty(t, closed)
	unlock()
	select {
	case <-applied:
	case <-time.After(time.Second):
		t.Fatal("accepted event not completed")
	}
	receive(t, closed)
	receive(t, closed)
	require.False(t, r.send(roomEvent{kind: evSendMap, participant: p}))
	require.Empty(t, r.inputs)
	require.Empty(t, r.outputs)
	require.Empty(t, *r.routing.Load())
}

// A reserve-only change affects the common layout. Every ready listener
// receives the map; only a listener whose own mic was in Top-5 changes audio.
func TestRouterReserveOnlyChangeAndSelfExclusion(t *testing.T) {
	names := []string{"alice", "bob", "carl", "dana", "eva", "frank", "grace"}
	r := testRoom(t, names...)
	type listener struct {
		p       *ParticipantImpl
		maps    <-chan [slotCount]string
		packets chan rtp.Packet
	}
	listeners := map[string]listener{}
	for _, id := range []string{"alice", "bob", "viewer"} {
		p := slotParticipant(t, livekit.ParticipantIdentity(id), true)
		maps := slotMaps(t, p)
		p.onPrimaryTransportFullyEstablished()
		require.NoError(t, r.join(p, &livekit.JoinResponse{}))
		require.Equal(t, [slotCount]string{}, receive(t, maps))
		packets := make(chan rtp.Packet, 32)
		for i, out := range r.outputs[p] {
			bindSlot(t, out, webrtc.SSRC(100+i), packets)
		}
		listeners[id] = listener{p, maps, packets}
	}
	at := time.Now()
	var inputs []*input
	for _, name := range names {
		inputs = append(inputs, testInput(r, name))
	}
	push := func(seq uint64, forward bool) {
		for i, in := range inputs {
			pkt := testPacket(uint64(i+1), seq, byte(i))
			pkt.Arrival = at.Add(time.Duration(seq) * routeInterval).UnixNano()
			if forward {
				pushSynthetic(r, in, pkt, 0)
			} else {
				_, ok := in.accept(pkt, 0)
				require.True(t, ok)
			}
		}
	}
	check := func(reserve string, seq uint64) {
		t.Helper()
		for self, l := range listeners {
			want := [slotCount]string{"alice", "bob", "carl", "dana", "eva"}
			for i, name := range want {
				if name == self {
					want[i] = reserve
				}
			}
			require.Equal(t, want, receive(t, l.maps))
		}
		push(seq, true)
		for self, l := range listeners {
			var got [slotCount]string
			for len(l.packets) > 0 {
				pkt := <-l.packets
				i := pkt.SSRC - 100
				require.Empty(t, got[i])
				got[i] = names[pkt.Payload[3]]
				require.NotEqual(t, self, got[i])
				require.Equal(t, uint16(seq-2), pkt.SequenceNumber)
				require.Equal(t, uint32(seq-2)*960, pkt.Timestamp)
				require.Equal(t, seq == 2 || (seq == 3 && names[i] == self), pkt.Marker)
			}
			want := [slotCount]string{"alice", "bob", "carl", "dana", "eva"}
			for i, name := range want {
				if name == self {
					want[i] = reserve
				}
			}
			require.Equal(t, want, got)
		}
	}
	push(1, false)
	check("frank", 2)
	previous := r.routing.Load()
	require.True(t, r.send(roomEvent{kind: evRemoveInput, input: inputs[5]}))
	check("grace", 3)
	require.True(t, r.send(roomEvent{kind: evRemoveInput, input: inputs[6]}))
	check("", 4)
	require.Len(t, (*previous)[inputs[5]], 2)
	require.NotContains(t, *r.routing.Load(), inputs[5])
	for _, l := range listeners {
		slotMapEmpty(t, l.p, l.maps)
	}
}

func TestRouterPermissionJoinAndLeaveWithUnchangedTop(t *testing.T) {
	rm, r := slotRoom(t, "alice")
	p := slotParticipant(t, "bob", true)
	maps := slotMaps(t, p)
	joinSlotParticipant(t, rm, p)
	p.onPrimaryTransportFullyEstablished()
	require.Equal(t, [slotCount]string{}, receive(t, maps))
	packets := make(chan rtp.Packet, 8)
	bindSlot(t, r.outputs[p][0], 100, packets)
	in := testInput(r, "alice")
	pushSynthetic(r, in, testPacket(1, 1, 'a'), 0)
	require.Equal(t, [slotCount]string{"alice"}, receive(t, maps))
	pushSynthetic(r, in, testPacket(1, 2, 'b'), 0)
	require.Equal(t, byte('b'), receive(t, packets).Payload[3])
	require.True(t, p.SetPermission(&livekit.ParticipantPermission{}))
	pushSynthetic(r, in, testPacket(1, 3, 'x'), 0)
	require.Empty(t, *r.routing.Load())
	empty(t, packets)
	require.True(t, p.SetPermission(&livekit.ParticipantPermission{CanSubscribe: true}))
	require.Equal(t, [slotCount]string{"alice"}, receive(t, maps))
	pushSynthetic(r, in, testPacket(1, 4, 'c'), 0)
	require.Equal(t, byte('c'), receive(t, packets).Payload[3])
	require.True(t, r.send(roomEvent{kind: evLeave, participant: p}))
	r.sendMap(p)
	pushSynthetic(r, in, testPacket(1, 5, 'x'), 0)
	require.Empty(t, *r.routing.Load())
	empty(t, packets)
	slotMapEmpty(t, p, maps)
}
