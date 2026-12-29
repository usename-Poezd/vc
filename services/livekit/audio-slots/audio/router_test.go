package audio

import (
	"bytes"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pion/rtp"
)

// Управляем моментом пересчёта и ходом времени. RTP и карты проходят через
// настоящие очереди и горутины слушателей.
func withRoom(t *testing.T, test func(*testing.T, *Room)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		r := newRoom()
		defer r.Close()
		test(t, r)
	})
}

type routerOutput struct {
	index               int
	packet              rtp.Packet
	sequence, timestamp uint64
}

func routerPacket(sequence uint64, tag byte) *rtp.Packet {
	return &rtp.Packet{
		Header:  rtp.Header{Version: 2, PayloadType: 111, SequenceNumber: uint16(sequence), Timestamp: uint32(sequence * 960), SSRC: 42},
		Payload: []byte{0xf8, 0x80, tag, 2, 3},
	}
}

func push(s *Source, seq uint64, tag byte) {
	s.Push(routerPacket(seq, tag), 0, seq, seq*960, 1)
}

func capture(output chan<- routerOutput) func(int, *rtp.Packet, uint64, uint64) {
	return func(index int, packet *rtp.Packet, seq, stamp uint64) {
		saved := *packet
		saved.Payload = bytes.Clone(packet.Payload)
		output <- routerOutput{index, saved, seq, stamp}
	}
}

func receive[T any](t *testing.T, output <-chan T) T {
	t.Helper()
	synctest.Wait()
	select {
	case v := <-output:
		return v
	default:
		t.Fatal("no delivery")
		var zero T
		return zero
	}
}

func empty[T any](t *testing.T, output <-chan T) {
	t.Helper()
	synctest.Wait()
	select {
	case v := <-output:
		t.Fatalf("unexpected delivery: %+v", v)
	default:
	}
}

func enableAll(l *Listener) {
	var enabled [SlotCount]bool
	for i := range enabled {
		enabled[i] = true
	}
	l.Enable(enabled)
}

func expectMap(t *testing.T, maps <-chan [SlotCount]string, want [SlotCount]string) {
	t.Helper()
	if got := receive(t, maps); got != want {
		t.Fatalf("map: %v, want %v", got, want)
	}
}

func TestRouterIngressDuringRankingRetainsSlot(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		out := make(chan routerOutput, 2)
		l := r.AddListener("listener", capture(out), nil)
		enableAll(l)
		src := r.AddSource("alice", nil)
		tick := time.Now()
		time.Sleep(time.Millisecond)
		push(src, 1, 'a')
		r.mu.Lock()
		r.rebuildLocked(tick)
		r.mu.Unlock()
		push(src, 2, 'b')
		if got := receive(t, out); got.index != 0 || got.packet.Payload[2] != 'b' {
			t.Fatalf("fresh microphone displaced or onset buffered: %+v", got)
		}
		empty(t, out)
	})
}

func TestRouterSixAuthorsSelfExclusionDisabledAndSlotStability(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		output := make(chan routerOutput, 16)
		maps := make(chan [SlotCount]string, 8)
		l := r.AddListener("a", capture(output), func(users [SlotCount]string) { maps <- users })
		speak(t, r, 30, "a", "b", "c", "d", "e", "f", "g")
		r.update()
		l.Refresh()
		want := [SlotCount]string{"b", "c", "d", "e", "f"}
		expectMap(t, maps, want)
		for user, s := range r.sources {
			push(s, 2, user[0])
		}
		empty(t, output)
		enableAll(l)
		for user, s := range r.sources {
			push(s, 3, user[0])
		}
		var received [SlotCount]string
		for range SlotCount {
			got := receive(t, output)
			received[got.index] = string(got.packet.Payload[2])
		}
		if received != want {
			t.Fatalf("delivered %v, want %v", received, want)
		}
		empty(t, output)
		time.Sleep(40 * time.Millisecond)
		for i, user := range want {
			speak(t, r, byte(24-5*i), user)
		}
		r.update()
		empty(t, maps)
		l.Refresh()
		expectMap(t, maps, want)
		r.sources["b"].Mute(true)
		expectMap(t, maps, [SlotCount]string{"g", "c", "d", "e", "f"})
		r.sources["e"].Close()
		expectMap(t, maps, [SlotCount]string{"g", "c", "d", "", "f"})
	})
}

func TestRouterPermissionsStopAtSixAndRecheckBeforeDelivery(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		output := make(chan routerOutput, 16)
		maps := make(chan [SlotCount]string, 8)
		l := r.AddListener("listener", capture(output), func(users [SlotCount]string) { maps <- users })
		enableAll(l)
		var denied atomic.Bool
		for i := range 10 {
			tag := byte('a' + i)
			s := r.AddSource(string(tag), func(string) bool { return i >= 4 && !denied.Load() })
			push(s, 1, tag)
		}
		r.update()
		l.Refresh()
		expectMap(t, maps, [SlotCount]string{"e", "f"})
		for user, s := range r.sources {
			push(s, 2, user[0])
		}
		var tags [SlotCount]byte
		for range 2 {
			got := receive(t, output)
			tags[got.index] = got.packet.Payload[2]
		}
		if tags != [SlotCount]byte{'e', 'f'} {
			t.Fatalf("restricted ranking delivered %q instead of e,f", tags)
		}
		empty(t, output)
		denied.Store(true)
		push(r.sources["e"], 3, 'x')
		push(r.sources["f"], 3, 'x')
		l.Refresh()
		expectMap(t, maps, [SlotCount]string{})
		empty(t, output)
		// Вне шестёрки замены нет. При явном изменении прав пересчёт немедленный.
		denied.Store(false)
		r.sources["a"].Close()
		expectMap(t, maps, [SlotCount]string{"e", "f", "g"})
		denied.Store(true)
		r.PermissionsChanged()
		expectMap(t, maps, [SlotCount]string{})
	})
}

func TestRouterRevokedSpeakerReplacedBySixthOnNextTick(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		output := make(chan routerOutput, 4)
		maps := make(chan [SlotCount]string, 4)
		l := r.AddListener("listener", capture(output), func(users [SlotCount]string) { maps <- users })
		enableAll(l)
		var denied atomic.Bool
		s := r.AddSource("a", func(string) bool { return !denied.Load() })
		speak(t, r, 30, "a", "b", "c", "d", "e", "f")
		r.update()
		l.Refresh()
		expectMap(t, maps, [SlotCount]string{"a", "b", "c", "d", "e"})
		denied.Store(true)
		push(s, 2, 'x')
		empty(t, output)
		empty(t, maps)
		r.update()
		expectMap(t, maps, [SlotCount]string{"f", "b", "c", "d", "e"})
		push(r.sources["f"], 2, 'f')
		if got := receive(t, output); got.index != 0 || got.packet.Payload[2] != 'f' {
			t.Fatalf("sixth speaker did not take revoked slot: %+v", got)
		}
	})
}

func TestRouterReplacementRetiresPreviousPublication(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		output := make(chan routerOutput, 8)
		l := r.AddListener("listener", capture(output), nil)
		enableAll(l)
		old := r.AddSource("author", nil)
		push(old, 1, 'a')
		r.update()
		push(old, 2, 'a')
		first := receive(t, output)
		fresh := r.AddSource("author", nil)
		push(old, 3, 'x')
		push(fresh, 1, 'n')
		r.update()
		old.Close()
		push(old, 4, 'x')
		push(fresh, 2, 'n')
		got := receive(t, output)
		if got.packet.Payload[2] != 'n' || !got.packet.Marker || got.sequence != first.sequence+1 {
			t.Fatalf("replacement with the same SSRC: %+v", got)
		}
		fresh.Close()
		push(old, 5, 'x')
		r.update()
		push(old, 6, 'x')
		empty(t, output)
	})
}

// Первый write заблокирован. Все последующие пакеты проходят через очередь.
func blockedListener(r *Room, output chan<- routerOutput) (*Listener, func()) {
	release := make(chan struct{})
	l := r.AddListener("slow", func(i int, pkt *rtp.Packet, seq, ts uint64) {
		<-release
		capture(output)(i, pkt, seq, ts)
	}, nil)
	enableAll(l)
	return l, sync.OnceFunc(func() { close(release) })
}

func TestRouterSlowReceiverBoundedQueueDoesNotBlockRTPOrOtherListeners(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		slowOutput := make(chan routerOutput, 64)
		slow, release := blockedListener(r, slowOutput)
		defer release()
		fastOutput := make(chan routerOutput, 256)
		fast := r.AddListener("fast", capture(fastOutput), nil)
		enableAll(fast)
		s := r.AddSource("author", nil)
		push(s, 1, 'a')
		r.update()
		push(s, 2, 2)
		receive(t, fastOutput)
		for seq := uint64(3); seq < 200; seq++ {
			push(s, seq, byte(seq))
		}
		if got := slow.Dropped(); got != 197-packetQueue {
			t.Fatalf("dropped %d, want %d", got, 197-packetQueue)
		}
		receive(t, fastOutput)
		release()
		if got := receive(t, slowOutput); got.packet.Payload[2] != 2 {
			t.Fatal("first write changed under backpressure")
		}
		for seq := 200 - packetQueue; seq < 200; seq++ {
			got := receive(t, slowOutput)
			if got.packet.Payload[2] != byte(seq) || got.sequence != uint64(seq-2) {
				t.Fatalf("oldest packet not evicted or loss collapsed at %d: %+v", seq, got)
			}
		}
		empty(t, slowOutput)
	})
}

func TestRouterCloseDrainsQueueWithoutWaitingForWrite(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		output := make(chan routerOutput, 4)
		slow, release := blockedListener(r, output)
		defer release()
		s := r.AddSource("author", nil)
		push(s, 1, 'a')
		r.update()
		push(s, 2, 'a')
		synctest.Wait()
		push(s, 3, 'b')
		slow.Close()
		push(s, 4, 'c')
		release()
		if got := receive(t, output); got.packet.Payload[2] != 'a' {
			t.Fatalf("lost in-flight write: %+v", got)
		}
		empty(t, output)
	})
}

func TestRouterOwnsBorrowedPayloadAndInvalidatesQueuedPackets(t *testing.T) {
	for _, action := range []string{"resubscribe", "mute", "A/B/A", "republish", "stream", "TTL"} {
		t.Run(action, func(t *testing.T) {
			withRoom(t, func(t *testing.T, r *Room) {
				output := make(chan routerOutput, 8)
				l, release := blockedListener(r, output)
				defer release()
				var denied atomic.Bool
				a := r.AddSource("a", func(string) bool { return !denied.Load() })
				push(a, 1, 'a')
				r.update()
				borrowed := routerPacket(2, 'a')
				a.Push(borrowed, 0, 2, 1920, 1)
				synctest.Wait()
				borrowed.Payload[2] = 'x'
				push(a, 3, 'x')
				seq, stream := uint64(80), uint64(1)
				switch action {
				case "resubscribe":
					l.Enable([SlotCount]bool{})
					enableAll(l)
				case "mute":
					a.Mute(true)
					push(a, 4, 'x')
					a.Mute(false)
					push(a, 5, 'x')
					r.update()
				case "A/B/A":
					denied.Store(true)
					b := r.AddSource("b", nil)
					push(b, 1, 'b')
					r.PermissionsChanged()
					push(b, 2, 'b')
					denied.Store(false)
					b.Close()
					push(a, 3, 'x') // Повтор последнего пакета A.
				case "republish":
					a = r.AddSource("a", nil)
					push(a, 1, 'x')
					r.update()
				case "stream":
					seq, stream = 0, 2
				case "TTL":
					time.Sleep(packetTTL)
				}
				a.Push(routerPacket(seq, 'n'), 0, seq, seq*960, stream)
				release()
				if got := receive(t, output); got.packet.Payload[2] != 'a' {
					t.Fatalf("borrowed payload changed: %+v", got)
				}
				got := receive(t, output)
				if got.packet.Payload[2] != 'n' || got.index != 0 {
					t.Fatalf("stale queue survived %s: %+v", action, got)
				}
				if action == "TTL" {
					if got.sequence != seq-2 || got.timestamp != (seq-2)*960 || got.packet.Marker {
						t.Fatalf("TTL collapsed RTP loss: %+v", got)
					}
				} else if got.sequence != 1 || got.timestamp != 960 || !got.packet.Marker {
					t.Fatalf("slot did not splice after %s: %+v", action, got)
				}
				empty(t, output)
			})
		})
	}
}

func TestRouterMapReadinessCoalescingAndSlowCallback(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		maps := make(chan [SlotCount]string, 8)
		output := make(chan routerOutput, 8)
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		l := r.AddListener("listener", capture(output), func(users [SlotCount]string) {
			maps <- users
			<-release
		})
		speak(t, r, 30, "a")
		r.update()
		empty(t, maps)
		speak(t, r, 30, "b")
		r.update()
		empty(t, maps)
		l.Refresh()
		expectMap(t, maps, [SlotCount]string{"a", "b"})
		enableAll(l)
		r.sources["a"].Close()
		speak(t, r, 30, "c")
		r.update()
		push(r.sources["c"], 2, 'c')
		if got := receive(t, output); got.index != 0 || got.packet.Payload[2] != 'c' {
			t.Fatal("map callback blocked RTP")
		}
		unblock()
		expectMap(t, maps, [SlotCount]string{"c", "b"})
		l.Enable([SlotCount]bool{})
		time.Sleep(3 * time.Second)
		empty(t, maps)
		l.Refresh()
		expectMap(t, maps, [SlotCount]string{"c", "b"})
		empty(t, maps)
	})
}

func TestRouterCloseDoesNotWaitForMap(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		maps := make(chan [SlotCount]string, 4)
		release := make(chan struct{})
		defer close(release)
		l := r.AddListener("listener", nil, func(users [SlotCount]string) { maps <- users; <-release })
		l.Refresh()
		expectMap(t, maps, [SlotCount]string{})
		l.Refresh()
		r.Close()
	})
}

func TestRouterSplicesReturningSpeakerWithoutResettingOtherSlots(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		output := make(chan routerOutput, 16)
		l := r.AddListener("listener", capture(output), nil)
		enableAll(l)
		var denied atomic.Bool
		a := r.AddSource("a", func(string) bool { return !denied.Load() })
		b := r.AddSource("b", func(string) bool { return denied.Load() })
		c := r.AddSource("c", nil)
		for _, s := range []*Source{a, b, c} {
			push(s, 1, s.user[0])
		}
		r.update()
		push(a, 2, 'a')
		push(c, 2, 'c')
		for i := range 2 {
			if got := receive(t, output); got.index != i || got.sequence != 0 || !got.packet.Marker {
				t.Fatalf("independent clock %d: %+v", i, got)
			}
		}
		time.Sleep(40 * time.Millisecond)
		denied.Store(true)
		r.PermissionsChanged()
		push(b, 23, 'b')
		if got := receive(t, output); got.index != 0 || got.packet.Payload[2] != 'b' || got.sequence != 1 || got.timestamp != 1920 || !got.packet.Marker {
			t.Fatalf("speaker B splice: %+v", got)
		}
		time.Sleep(10 * time.Millisecond)
		denied.Store(false)
		r.PermissionsChanged()
		push(a, 2, 'x')
		push(a, 9, 'a')
		if got := receive(t, output); got.index != 0 || got.packet.Payload[2] != 'a' || got.sequence != 2 || got.timestamp != 2880 || !got.packet.Marker {
			t.Fatalf("speaker A returned with stale RTP or clock: %+v", got)
		}
		l.Enable([SlotCount]bool{false, true})
		enableAll(l)
		push(c, 10, 'c')
		if got := receive(t, output); got.index != 1 || got.sequence != 8 || got.timestamp != 8*960 || got.packet.Marker {
			t.Fatalf("unchanged slot reset on another slot's change: %+v", got)
		}
	})
}

func TestRouterTimelineWrapLossDTXAndStreamRestart(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		output := make(chan routerOutput, 16)
		s := r.AddSource("a", nil)
		push(s, 1, 'a')
		r.update()
		l := r.AddListener("listener", capture(output), nil)
		enableAll(l)
		first := routerPacket(65534, 'a')
		first.Timestamp = 0xfffffc40
		first.Padding, first.Header.PaddingSize, first.PaddingSize = true, 7, 7
		first.CSRC, first.Raw, first.PayloadOffset = []uint32{1, 2}, []byte{1, 2, 3}, 28
		if err := first.SetExtension(3, []byte{17}); err != nil {
			t.Fatal(err)
		}
		s.Push(first, 3, 65534, 0xfffffc40, 1)
		got := receive(t, output)
		pkt := got.packet
		if pkt.SSRC != 0 || len(pkt.CSRC) != 0 || pkt.Extension || pkt.ExtensionProfile != 0 || len(pkt.Extensions) != 0 || pkt.Padding || pkt.Header.PaddingSize != 0 || pkt.PaddingSize != 0 || pkt.PayloadOffset != 0 || pkt.Raw != nil || pkt.Version != 2 || pkt.PayloadType != first.PayloadType || !pkt.Marker || !bytes.Equal(pkt.Payload, first.Payload) {
			t.Fatalf("input transport state leaked or Opus changed: %+v", pkt)
		}
		seq, stamp := uint64(65534+36000), uint64(0xfffffc40)+36000*960
		next := routerPacket(seq, 'n')
		next.Timestamp = uint32(stamp)
		s.Push(next, 0, seq, stamp, 1)
		got = receive(t, output)
		if got.sequence != 36000 || got.packet.SequenceNumber != 36000 || got.timestamp != 36000*960 || got.packet.Marker {
			t.Fatalf("36,000-packet gap rejected or collapsed: %+v", got)
		}
		s.Push(next, 0, seq, stamp, 1)
		s.Push(next, 0, seq-1, stamp+960, 1)
		s.Push(next, 0, seq+1, stamp, 1)
		s.Push(next, 0, seq+1, stamp-960, 1)
		for _, bad := range []*rtp.Packet{nil, {}, {Payload: []byte{0xfb, 0}}, {Header: rtp.Header{PayloadType: 13}, Payload: first.Payload}} {
			s.Push(bad, 0, seq+3, stamp+4800, 1)
		}
		dtx := routerPacket(seq+3, 'd')
		dtx.Payload = []byte{0xf8, 0xff, 0xfe}
		s.Push(dtx, 0, seq+3, stamp+4800, 1)
		got = receive(t, output)
		if got.sequence != 36003 || got.timestamp != 36000*960+4800 || !bytes.Equal(got.packet.Payload, dtx.Payload) {
			t.Fatalf("replay accepted or DTX collapsed: %+v", got)
		}
		seq, stamp = seq+65536, stamp+1<<32
		s.Push(next, 0, seq, stamp, 1)
		got = receive(t, output)
		if got.sequence != 36000+65536 || got.timestamp != 36000*960+1<<32 || got.packet.SequenceNumber != 36000 || got.packet.Timestamp != 36000*960 {
			t.Fatalf("output extension or wrap failed: %+v", got)
		}
		time.Sleep(40 * time.Millisecond)
		s.Push(routerPacket(0, 'r'), 0, 0, 0, 2)
		restart := receive(t, output)
		if !restart.packet.Marker || restart.sequence != got.sequence+1 || restart.timestamp != got.timestamp+1920 {
			t.Fatalf("same-SSRC restart: %+v", restart)
		}
		s.Push(next, 0, seq+1, stamp+960, 1)
		replacement := routerPacket(1, 's')
		replacement.SSRC++
		s.Push(replacement, 0, 1, 960, 3)
		if got := receive(t, output); got.packet.Payload[2] != 's' || !got.packet.Marker {
			t.Fatalf("retired stream returned or new SSRC not spliced: %+v", got)
		}
		s.Push(next, 0, seq+2, stamp+1920, 2)
		empty(t, output)
	})
}

func TestRouterTickerEvictsWithoutNewPacketsAndClosedRoomStaysClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRoom()
		defer r.Close()
		maps := make(chan [SlotCount]string, 8)
		l := r.AddListener("listener", nil, func(users [SlotCount]string) { maps <- users })
		l.Refresh()
		expectMap(t, maps, [SlotCount]string{})
		push(r.AddSource("author", nil), 1, 'a')
		time.Sleep(routeInterval)
		expectMap(t, maps, [SlotCount]string{"author"})
		time.Sleep(speechHold - routeInterval)
		expectMap(t, maps, [SlotCount]string{})
		r.Close()
		l.Refresh()
		push(r.AddSource("late", nil), 1, 'x')
		late := r.AddListener("late", nil, func(users [SlotCount]string) { maps <- users })
		late.Refresh()
		enableAll(late)
		late.Close()
		empty(t, maps)
	})
}
