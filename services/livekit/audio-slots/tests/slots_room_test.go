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

func (r *room) update() {
	r.dispatch(func() { r.rebuild(time.Now()) })
}

func testInput(r *room, author string) *input {
	in := &input{author: author}
	r.dispatch(func() { r.inputs[author] = in })
	return in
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

func bindSlots(t *testing.T, r *room, p *ParticipantImpl) <-chan rtp.Packet {
	t.Helper()
	packets := make(chan rtp.Packet, 32)
	for i, out := range r.outputs[p] {
		ctx := slotCapture{ssrc: webrtc.SSRC(100 + i), out: packets}
		_, err := out.Bind(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, out.Unbind(ctx)) })
	}
	return packets
}

// Сопоставляем содержимое каждого принятого RTP с картой того же клиента.
// SSRC в slotCapture обозначает физический выход, последний байт Opus — автора.
func TestRouterReserveOnlyChangeAndSelfExclusion(t *testing.T) {
	r := newRoomState(0)
	t.Cleanup(r.Close)
	type listener struct {
		maps <-chan [slotCount]string
		rtp  <-chan rtp.Packet
	}
	listeners := make(map[string]listener)
	for _, id := range []string{"alice", "bob", "frank", "viewer"} {
		p := slotParticipant(t, livekit.ParticipantIdentity(id), true)
		maps := slotMaps(t, p)
		p.onPrimaryTransportFullyEstablished()
		require.NoError(t, r.join(p, &livekit.JoinResponse{}))
		require.Equal(t, [slotCount]string{}, receive(t, maps))
		listeners[id] = listener{maps, bindSlots(t, r, p)}
	}
	at := time.Now()
	names := []string{"alice", "bob", "carl", "dana", "eva", "frank", "grace"}
	var inputs []*input
	for _, name := range names {
		inputs = append(inputs, testInput(r, name))
	}
	pushAll := func(seq uint64) {
		for i, in := range inputs {
			pkt := testPacket(uint64(i+1), seq, byte(i))
			pkt.Arrival = at.Add(time.Duration(seq) * routeInterval).UnixNano()
			if seq == 2 && names[i] == "eva" {
				// Eva выходит на первое место рейтинга, но остаётся в slot:4.
				require.NoError(t, pkt.Packet.SetExtension(1, []byte{5}))
			}
			r.processPacket(in, pkt, 1)
		}
	}
	check := func(reserve string, seq uint64) {
		t.Helper()
		pushAll(seq)
		for self, l := range listeners {
			want := [slotCount]string{"alice", "bob", "carl", "dana", "eva"}
			for i, name := range want {
				if name == self {
					want[i] = reserve
				}
			}
			mapped := receive(t, l.maps)
			require.Equal(t, want, mapped, self)
			var got [slotCount]string
			for len(l.rtp) > 0 {
				pkt := <-l.rtp
				i := pkt.SSRC - 100
				require.Empty(t, got[i], "duplicate slot %d for %s", i, self)
				got[i] = names[pkt.Payload[3]]
				require.Equal(t, uint16(seq-2), pkt.SequenceNumber)
				require.Equal(t, uint32(seq-2)*960, pkt.Timestamp)
				require.Equal(t, seq == 2 || names[i] == self && seq == 3, pkt.Marker)
			}
			require.Equal(t, mapped, got, self)
		}
	}
	pushAll(1)
	require.Empty(t, *r.routing.Load(), "RTP must not calculate Top")
	r.dispatch(func() { r.rebuild(at) }) // Пакеты новее начала пересчёта.
	check("frank", 2)
	snapshot := r.routing.Load()
	r.dispatch(func() { r.rebuild(at.Add(2 * routeInterval)) })
	require.Same(t, snapshot, r.routing.Load())
	// При смене только резерва карту получает и viewer, хотя его источники прежние.
	for i, reserve := range []string{"grace", ""} {
		r.dispatch(func() {
			delete(r.inputs, names[5+i])
			r.rebuild(at.Add(time.Duration(i+3) * routeInterval))
		})
		check(reserve, uint64(i+3))
	}
	require.Len(t, (*snapshot)[inputs[5]], 2, "old snapshot was mutated")
	require.NotContains(t, *r.routing.Load(), inputs[5])
}

func TestRouterPermissionJoinAndLeaveWithUnchangedTop(t *testing.T) {
	upstream := newRoomWithParticipants(t, testRoomOpts{})
	r := newRoomState(0)
	upstream.slots = r
	p := slotParticipant(t, "bob", true)
	p.setListener(upstream.LocalParticipantListener())
	t.Cleanup(p.ClearParticipantListener)
	maps := slotMaps(t, p)
	p.onPrimaryTransportFullyEstablished()
	var sources [slotCount]*input
	want := [slotCount]string{"a", "b", "c", "d", "e"}
	for i, name := range want {
		sources[i] = testInput(r, name)
		r.processPacket(sources[i], testPacket(uint64(i+1), 1, byte(i)), 0)
	}
	r.update()
	require.Empty(t, *r.routing.Load())
	require.NoError(t, r.join(p, &livekit.JoinResponse{}))
	packets := bindSlots(t, r, p)
	require.Equal(t, want, receive(t, maps))
	for range 2 {
		r.sendMap(p)
	}
	for range 2 {
		require.Equal(t, want, receive(t, maps))
	}
	push := func(seq uint64, audible bool) {
		t.Helper()
		for i, in := range sources {
			r.processPacket(in, testPacket(uint64(i+1), seq, byte(i)), 0)
			if audible {
				pkt := receive(t, packets)
				require.Equal(t, uint32(100+i), pkt.SSRC)
				require.Equal(t, byte(i), pkt.Payload[3])
			}
		}
		empty(t, packets)
	}
	push(2, true)
	require.True(t, p.SetPermission(&livekit.ParticipantPermission{}))
	push(3, false)
	require.True(t, p.SetPermission(&livekit.ParticipantPermission{CanSubscribe: true}))
	require.Equal(t, want, receive(t, maps))
	push(4, true)

	// Изменение Top во время запрета не должно оставить в очереди старую карту.
	require.True(t, p.SetPermission(&livekit.ParticipantPermission{}))
	r.sendMap(p)
	r.dispatch(func() { r.removeInput(sources[0]) })
	want[0] = ""
	require.True(t, p.SetPermission(&livekit.ParticipantPermission{CanSubscribe: true}))
	require.Equal(t, want, receive(t, maps))
	r.leave(p)
	r.sendMap(p)
	push(5, false)
	require.Empty(t, *r.routing.Load())
	slotMapEmpty(t, p, maps)
}

func TestRouterPublishesBeforeMapAndFinishesOldFanout(t *testing.T) {
	r := newRoomState(0)
	t.Cleanup(r.Close)
	one, two := slotParticipant(t, "one", true), slotParticipant(t, "two", true)
	for _, p := range []*ParticipantImpl{one, two} {
		require.NoError(t, r.join(p, &livekit.JoinResponse{}))
	}
	in := testInput(r, "alice")
	r.processPacket(in, testPacket(1, 1, 'a'), 0)
	// Блокируем проверку готовности карты. Оба маршрута уже должны работать.
	one.reliableDataInfo.joiningMessageLock.Lock()
	unlock := sync.OnceFunc(one.reliableDataInfo.joiningMessageLock.Unlock)
	defer unlock()
	done := make(chan struct{})
	go func() { r.update(); close(done) }()
	require.Eventually(t, func() bool { return len((*r.routing.Load())[in]) == 2 }, time.Second, time.Millisecond)
	empty(t, done)
	route := (*r.routing.Load())[in]
	first, second := make(chan rtp.Packet), make(chan rtp.Packet, 2)
	for i, ch := range []chan rtp.Packet{first, second} {
		ctx := slotCapture{ssrc: webrtc.SSRC(i + 1), out: ch}
		out := route[i]
		_, err := out.Bind(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, out.Unbind(ctx)) })
	}
	finished := make(chan struct{})
	go func() { r.processPacket(in, testPacket(1, 2, 'b'), 0); close(finished) }()
	require.Eventually(t, func() bool {
		if !route[0].clock.mu.TryLock() {
			return true
		}
		route[0].clock.mu.Unlock()
		return false
	}, time.Second, time.Millisecond)
	unlock()
	<-done
	r.leave(one)
	r.Close()
	require.Empty(t, *r.routing.Load())
	r.processPacket(in, testPacket(1, 3, 'c'), 0)
	require.Equal(t, byte('b'), receive(t, first).Payload[3])
	<-finished
	require.Equal(t, byte('b'), receive(t, second).Payload[3])
	empty(t, second)
}

func TestRouterTickerEvictsAndCloseCompletesAcceptedEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRoomState(routeInterval)
		in := testInput(r, "author")
		r.processPacket(in, testPacket(1, 1, 'a'), 0)
		time.Sleep(routeInterval)
		synctest.Wait()
		require.Same(t, in, r.slots[0])
		time.Sleep(speechHold - routeInterval)
		synctest.Wait()
		require.Nil(t, r.slots[0])
		entered, release := make(chan struct{}), make(chan struct{})
		applied := make(chan bool, 1)
		go func() { applied <- r.dispatch(func() { close(entered); <-release }) }()
		<-entered
		closed := make(chan bool, 2)
		for range 2 {
			go func() { r.Close(); closed <- true }()
		}
		synctest.Wait()
		empty(t, closed)
		close(release)
		require.True(t, <-applied)
		<-closed
		<-closed
		require.False(t, r.dispatch(func() { t.Error("late event was applied") }))
		require.Empty(t, r.inputs)
		require.Empty(t, r.outputs)
		require.Empty(t, *r.routing.Load())
	})
}
