package rtc

import (
	"fmt"
	"github.com/pion/rtp"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
)

var selectionEpoch = time.Unix(1, 0)

// A selector-only fixture has no event goroutine. These tests are its sole
// owner and drive rebuild with deterministic packet arrival times.
func selectionRoom() *room {
	r := &room{inputs: make(map[string]*input), outputs: make(map[*ParticipantImpl][slotCount]*output)}
	r.routing.Store(new(map[*input][]*output))
	return r
}

func selectionInput(r *room, author string) *input {
	in := &input{author: author}
	r.inputs[author] = in
	return in
}

func selectionPacket(t *testing.T, at time.Time, level byte, id uint8) *buffer.ExtPacket {
	t.Helper()
	pkt := testPacket(1, uint64(at.UnixNano()), 'v')
	pkt.Arrival = at.UnixNano()
	if err := pkt.Packet.SetExtension(id, []byte{level}); err != nil {
		t.Fatal(err)
	}
	return pkt
}

func selectionSpeak(t *testing.T, r *room, at time.Time, level byte, users ...string) {
	t.Helper()
	for _, user := range users {
		in := r.inputs[user]
		if in == nil {
			in = selectionInput(r, user)
		}
		in.accept(selectionPacket(t, at, level, 1), 1)
	}
}

func selectionExpectRank(t *testing.T, r *room, at time.Time, want ...string) {
	t.Helper()
	r.rebuild(at)
	ranked := make([]*input, 0, slotCount+1)
	for _, in := range r.inputs {
		if in.voice.priority > 0 {
			ranked = append(ranked, in)
		}
	}
	sort.Slice(ranked, func(i, j int) bool { return ranked[i].voice.priority > ranked[j].voice.priority })
	var got []string
	for _, in := range ranked {
		got = append(got, in.author)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("ranking: %v, want %v", got, want)
	}
}

func selectionExpectSlots(t *testing.T, r *room, at time.Time, want [slotCount + 1]string) {
	t.Helper()
	var got [slotCount + 1]string
	{
		r.rebuild(at)
		for i, in := range r.slots {
			if in != nil {
				got[i] = in.author
			}
		}
	}
	if got != want {
		t.Fatalf("slots: %v, want %v", got, want)
	}
}

func TestSelectorUsesNegotiatedLevelAndDoesNotRequireVBit(t *testing.T) {
	r := selectionRoom()
	now := selectionEpoch
	selectionSpeak(t, r, now, 12, "loud")
	selectionSpeak(t, r, now, 50|0x80, "quiet")
	selectionSpeak(t, r, now, 127|0x80, "silent")
	selectionSpeak(t, r, now, 66, "noise")
	selectionInput(r, "nil").accept(nil, 0)
	selectionExpectRank(t, r, now, "loud", "quiet")
	selectionInput(r, "missing-extension").accept(selectionPacket(t, now, 127, 2), 4)
	selectionExpectRank(t, r, now, "loud", "missing-extension", "quiet")
}

func TestSelectorFallbackRejectsDTXAndComfortNoise(t *testing.T) {
	r := selectionRoom()
	in := selectionInput(r, "noise")
	for i, payload := range [][]byte{
		nil, {0xf8}, {0xf8, 1}, {0xf8, 0xff, 0xfe}, {0xf9, 0xff, 0xfe, 0xff, 0xfe},
		{0xfb, 0x42, 5, 0xff, 0xfe, 0xff, 0xfe, 0, 0, 0, 0, 0, 0},
	} {
		now := selectionEpoch.Add(time.Duration(i) * routeInterval)
		pkt := selectionPacket(t, now, 1|0x80, 1)
		pkt.Packet.Payload = payload
		in.accept(pkt, 1)
		selectionExpectRank(t, r, now)
	}
	now := selectionEpoch.Add(time.Second)
	pkt := testPacket(2, 1, 'c')
	pkt.Arrival = now.UnixNano()
	pkt.Packet.PayloadType = 13
	selectionInput(r, "cn").accept(pkt, 0)
	pkt = testPacket(3, 1, 's')
	pkt.Arrival = now.UnixNano()
	selectionInput(r, "speech").accept(pkt, 0)
	selectionExpectRank(t, r, now, "speech")
}

func TestSelectorShortPauseLongPauseRemovalAndRestart(t *testing.T) {
	r := selectionRoom()
	now := selectionEpoch
	selectionSpeak(t, r, now, 30, "speaker")
	selectionSpeak(t, r, now.Add(20*time.Millisecond), 127, "speaker")
	selectionExpectRank(t, r, now.Add(100*time.Millisecond), "speaker")
	selectionSpeak(t, r, now.Add(170*time.Millisecond), 127, "speaker")
	selectionExpectRank(t, r, now.Add(speechHold))
	selectionSpeak(t, r, now.Add(200*time.Millisecond), 30, "speaker")
	selectionExpectRank(t, r, now.Add(200*time.Millisecond), "speaker")
	delete(r.inputs, "speaker")
	selectionExpectRank(t, r, now.Add(200*time.Millisecond))
}

func TestSelectorKeepsPrimaryAndReserveOnTies(t *testing.T) {
	r := selectionRoom()
	now := selectionEpoch
	selectionSpeak(t, r, now, 30, "b", "c", "d", "e", "f")
	selectionExpectRank(t, r, now, "b", "c", "d", "e", "f")
	selectionSpeak(t, r, now, 30, "a")
	selectionExpectRank(t, r, now, "b", "c", "d", "e", "f", "a")
	selectionSpeak(t, r, now, 30, "0")
	now = now.Add(onsetDelay)
	selectionSpeak(t, r, now, 30, "0", "a", "b", "c", "d", "e", "f")
	selectionExpectRank(t, r, now, "b", "c", "d", "e", "f", "a")
	r.inputs["b"].voice = voice{}
	selectionExpectRank(t, r, now, "c", "d", "e", "f", "a", "0")
}

func TestSelectorDistinguishesMissingRTPFromSilence(t *testing.T) {
	r := selectionRoom()
	now := selectionEpoch
	selectionSpeak(t, r, now, 30, "a", "b", "c", "d", "e", "f")
	selectionExpectRank(t, r, now, "a", "b", "c", "d", "e", "f")
	selectionSpeak(t, r, now, 29, "g")
	now = now.Add(onsetDelay)
	selectionSpeak(t, r, now, 30, "b", "c", "d", "e", "f")
	selectionExpectRank(t, r, now, "a", "b", "c", "d", "e", "f")
	selectionSpeak(t, r, now, 127, "a")
	selectionExpectRank(t, r, now, "b", "c", "d", "e", "f", "g")
}

func TestSelectorRestartBeforeExpirationTickLosesPriority(t *testing.T) {
	r := selectionRoom()
	now := selectionEpoch
	selectionSpeak(t, r, now, 30, "a")
	selectionExpectRank(t, r, now, "a")
	others := []string{"b", "c", "d", "e", "f", "g"}
	selectionSpeak(t, r, now, 30, others...)
	selectionSpeak(t, r, now.Add(onsetDelay), 30, others...)
	now = now.Add(speechHold)
	selectionSpeak(t, r, now, 30, others...)
	selectionSpeak(t, r, now, 30, "a")
	selectionExpectRank(t, r, now, others...)
}

func TestSelectorStreamRestartKeepsPriorityUntilSpeechHold(t *testing.T) {
	r := selectionRoom()
	now := selectionEpoch
	selectionSpeak(t, r, now, 30, "z")
	selectionExpectRank(t, r, now, "z")
	others := []string{"a", "b", "c", "d", "e", "f"}
	selectionSpeak(t, r, now, 30, others...)
	now = now.Add(onsetDelay)
	selectionSpeak(t, r, now, 30, others...)
	pkt := selectionPacket(t, now, 30, 1)
	pkt.StreamGeneration, pkt.ExtSequenceNumber, pkt.ExtTimestamp = 2, 0, 0
	in := r.inputs["z"]
	in.accept(pkt, 1)
	selectionExpectRank(t, r, now, "z", "a", "b", "c", "d", "e")
	now = now.Add(speechHold - time.Millisecond)
	selectionSpeak(t, r, now, 30, others...)
	selectionExpectRank(t, r, now, "z", "a", "b", "c", "d", "e")
	selectionExpectRank(t, r, now.Add(time.Millisecond), others...)
}

func TestSelectorHysteresisAndBoundedLoudOnset(t *testing.T) {
	r := selectionRoom()
	now := selectionEpoch
	users := []string{"a", "b", "c", "d", "e", "f"}
	selectionSpeak(t, r, now, 35, users...)
	selectionExpectRank(t, r, now, users...)
	selectionSpeak(t, r, now, 33, "new")
	selectionExpectRank(t, r, now, users...)
	now = now.Add(20 * time.Millisecond)
	selectionSpeak(t, r, now, 0, "new")
	selectionExpectRank(t, r, now, "new", "a", "b", "c", "d", "e")
	selectionExpectRank(t, r, now.Add(time.Second))
}

func TestSelectorHysteresisCannotStarveMarginallyLouderSpeech(t *testing.T) {
	r := selectionRoom()
	now := selectionEpoch
	users := []string{"a", "b", "c", "d", "e", "f"}
	selectionSpeak(t, r, now, 35, users...)
	selectionExpectRank(t, r, now, users...)
	selectionSpeak(t, r, now, 34, "new")
	selectionExpectRank(t, r, now, users...)
	for tick := range 6 {
		now = now.Add(routeInterval)
		selectionSpeak(t, r, now, 35, users...)
		selectionSpeak(t, r, now, 34, "new")
		if tick < 5 {
			selectionExpectRank(t, r, now, users...)
		} else {
			selectionExpectRank(t, r, now, "new", "a", "b", "c", "d", "e")
		}
	}
}

func TestSelectorLatePacketsDoNotReviveSpeech(t *testing.T) {
	r := selectionRoom()
	now := selectionEpoch
	selectionSpeak(t, r, now, 30, "speaker")
	selectionExpectRank(t, r, now, "speaker")
	in := r.inputs["speaker"]
	pkt := selectionPacket(t, now.Add(speechHold), 0, 1)
	pkt.IsOutOfOrder = true
	if duration, ok := in.accept(pkt, 1); !ok || duration != 960 {
		t.Fatalf("late packet rejected before the output timeline: duration=%d, accepted=%t", duration, ok)
	}
	selectionExpectRank(t, r, now.Add(speechHold))
}

func TestSelectorTopCapsAtSixAndUsesAuthorToBreakTies(t *testing.T) {
	r := selectionRoom()
	now := selectionEpoch
	selectionSpeak(t, r, now, 30, "h", "f", "d", "b", "g", "e", "c", "a")
	selectionExpectRank(t, r, now, "a", "b", "c", "d", "e", "f")
}

func TestSelectorStableIndicesFollowMembershipNotRanking(t *testing.T) {
	r := selectionRoom()
	now := selectionEpoch
	selectionSpeak(t, r, now, 30, "a", "b", "c", "d", "e", "f")
	selectionExpectSlots(t, r, now, [slotCount + 1]string{"a", "b", "c", "d", "e", "f"})
	now = now.Add(routeInterval)
	selectionSpeak(t, r, now, 0, "e")
	selectionExpectRank(t, r, now, "e", "a", "b", "c", "d", "f")
	selectionExpectSlots(t, r, now, [slotCount + 1]string{"a", "b", "c", "d", "e", "f"})
	selectionSpeak(t, r, now, 0, "g")
	selectionExpectSlots(t, r, now, [slotCount + 1]string{"a", "b", "c", "g", "e", "d"})
	r.inputs["b"].voice = voice{}
	selectionExpectSlots(t, r, now, [slotCount + 1]string{"a", "d", "c", "g", "e", "f"})
}

func TestSelectorRankingPriorityIsIndependentOfSlotIndex(t *testing.T) {
	r := selectionRoom()
	now := selectionEpoch
	users := []string{"a", "b", "c", "d", "e", "f"}
	selectionSpeak(t, r, now, 30, users...)
	want := [slotCount + 1]string{"a", "b", "c", "d", "e", "f"}
	selectionExpectSlots(t, r, now, want)
	now = now.Add(routeInterval)
	selectionSpeak(t, r, now, 0, "e")
	selectionExpectSlots(t, r, now, want)
	// Let the score return to a rounded tie while refreshing priority each tick.
	// E must retain first rank even though its physical slot is still index four.
	for range 30 {
		now = now.Add(routeInterval)
		selectionSpeak(t, r, now, 30, users...)
		r.rebuild(now)
	}
	selectionExpectRank(t, r, now, "e", "a", "b", "c", "d", "f")
	selectionExpectSlots(t, r, now, want)
}

// Для проверки маршрутов без записи RTP не нужны PeerConnection.
func selectionListener(user string) *ParticipantImpl {
	p := &ParticipantImpl{params: ParticipantParams{Identity: livekit.ParticipantIdentity(user)}}
	grants := &auth.ClaimGrants{Video: &auth.VideoGrant{}}
	grants.Video.SetCanSubscribe(true)
	p.grants.Store(grants)
	p.state.Store(livekit.ParticipantInfo_JOINED)
	return p
}

func TestSelectorReserveReplacesOnlySelfAtTheSameIndex(t *testing.T) {
	r := selectionRoom()
	now := selectionEpoch
	users := []string{"alice", "bob", "carl", "dana", "eva", "frank", "grace"}
	selectionSpeak(t, r, now, 30, users...)
	participants := make([]*ParticipantImpl, len(users))
	for i, user := range users {
		p := selectionListener(user)
		participants[i] = p
		{
			var outs [slotCount]*output
			for j := range outs {
				outs[j] = &output{}
			}
			r.outputs[p] = outs
		}
	}
	selectionExpectSlots(t, r, now, [slotCount + 1]string{"alice", "bob", "carl", "dana", "eva", "frank"})
	{
		routes := *r.routing.Load()
		wantCounts := make(map[*input]int)
		for j, user := range users {
			for i := range slotCount {
				want := users[i]
				if want == user {
					want = "frank"
				}
				in := r.source(i, user)
				if in == nil || in.author != want {
					t.Errorf("%s slot %d: source %v, want %s", user, i, in, want)
					continue
				}
				out := r.outputs[participants[j]][i]
				if !slices.Contains(routes[in], out) {
					t.Errorf("%s slot %d: missing route from %s", user, i, want)
				}
				wantCounts[in]++
			}
		}
		for _, in := range r.inputs {
			if got, want := len(routes[in]), wantCounts[in]; got != want {
				t.Errorf("%s: %d routes, want %d", in.author, got, want)
			}
		}
	}
}

func TestSelectorEmptySlotsAndReserveStaySilentWithoutCompaction(t *testing.T) {
	r := selectionRoom()
	now := selectionEpoch
	selectionExpectRank(t, r, now)
	selectionExpectSlots(t, r, now, [slotCount + 1]string{})
	if routes := r.routing.Load(); routes == nil || len(*routes) != 0 {
		t.Fatal("empty room has no published empty routing snapshot")
	}
	{
		for i := range slotCount {
			if in := r.source(i, "listener"); in != nil {
				t.Errorf("empty slot %d has source %s", i, in.author)
			}
		}
	}
	selectionSpeak(t, r, now, 30, "a", "b", "c")
	selectionExpectSlots(t, r, now, [slotCount + 1]string{"a", "b", "c"})
	r.inputs["b"].voice = voice{}
	selectionExpectSlots(t, r, now, [slotCount + 1]string{"a", "", "c"})
	{
		for i, want := range [slotCount]string{"", "", "c", "", ""} {
			in := r.source(i, "a")
			if want == "" {
				if in != nil {
					t.Errorf("slot %d: source %s without a reserve", i, in.author)
				}
			} else if in == nil || in.author != want {
				t.Errorf("slot %d: source %v, want %s", i, in, want)
			}
		}
	}
	selectionExpectSlots(t, r, now.Add(speechHold), [slotCount + 1]string{})
}

func TestTimelineUsesOpusDurationAndWallClockAtSplice(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload []byte
		gap     time.Duration
		want    uint64
	}{
		{"SILK 60 ms short wall gap", []byte{0x18, 1, 2, 3}, 5 * time.Millisecond, 2880},
		{"CELT 2.5 ms", []byte{0x80, 1, 2, 3}, time.Millisecond, 120},
		{"two CELT frames", []byte{0xf9, 1, 2, 3, 4, 5, 6}, time.Millisecond, 1920},
		{"DTX wall gap", []byte{0xf8, 0xff, 0xfe}, time.Second, 48000},
		{"long wall gap", []byte{0xf8, 1, 2, 3}, 25 * time.Hour, 25 * 60 * 60 * 48000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := newTestOutput(t, "duration")
			wire := make(chan rtp.Packet, 2)
			bindSlot(t, out, 100, wire)
			now := selectionEpoch
			duration, _, valid := opusInfo(tc.payload)
			if !valid {
				t.Fatal("invalid Opus fixture")
			}
			pkt := testPacket(41, 5120, 'a')
			pkt.Arrival = now.UnixNano()
			pkt.Packet.Payload = tc.payload
			out.forward(pkt, duration)
			first := receive(t, wire)
			if first.SequenceNumber != 0 || first.Timestamp != 0 || !first.Marker {
				t.Fatalf("first packet: %+v", first.Header)
			}
			pkt = testPacket(72, 832, 'c')
			pkt.Arrival = now.Add(tc.gap).UnixNano()
			out.forward(pkt, 960)
			second := receive(t, wire)
			if second.SequenceNumber != 1 || second.Timestamp != uint32(tc.want) || out.clock.lastTS != tc.want || out.clock.lastAt != pkt.Arrival || !second.Marker {
				t.Fatalf("splice: %+v, ext=%d; want ts=%d", second.Header, out.clock.lastTS, tc.want)
			}
		})
	}
}

func TestOpusFramingDurationsAndMalformedPackets(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload []byte
		samples uint32
		voiced  bool
		valid   bool
	}{
		{"SILK 10 ms", []byte{0, 1, 2, 3}, 480, true, true},
		{"SILK 40 ms", []byte{0x10, 1, 2, 3}, 1920, true, true},
		{"hybrid 20 ms", []byte{0x68, 1, 2, 3}, 960, true, true},
		{"CELT 5 ms", []byte{0x88, 1, 2, 3}, 240, true, true},
		{"CELT 10 ms", []byte{0x90, 1, 2, 3}, 480, true, true},
		{"VBR two frames", []byte{0xfa, 3, 1, 2, 3, 4}, 1920, true, true},
		{"VBR extended size", append([]byte{0xfa, 252, 0}, make([]byte, 253)...), 1920, true, true},
		{"continued padding", append([]byte{0xfb, 0x41, 255, 0, 0xff, 0xfe}, make([]byte, 254)...), 960, false, true},
		{"VBR three frames", []byte{0xfb, 0x83, 1, 3, 1, 2, 3, 4, 5}, 2880, true, true},
		{"CBR max duration", []byte{0xfb, 6, 1, 2, 3, 4, 5, 6}, 5760, false, true},
		{"empty", nil, 0, false, false},
		{"odd CBR", []byte{0xf9, 1, 2, 3}, 0, false, false},
		{"no VBR size", []byte{0xfa}, 0, false, false},
		{"truncated extended size", []byte{0xfa, 252}, 0, false, false},
		{"frame overruns payload", []byte{0xfa, 10, 1}, 0, false, false},
		{"no frame control", []byte{0xfb}, 0, false, false},
		{"zero frame count", []byte{0xfb, 0}, 0, false, false},
		{"over 120 ms", []byte{0xfb, 7}, 0, false, false},
		{"missing padding count", []byte{0xfb, 0x41}, 0, false, false},
		{"truncated padding count", []byte{0xfb, 0x41, 255}, 0, false, false},
		{"padding overruns payload", []byte{0xfb, 0x41, 3, 0}, 0, false, false},
		{"missing VBR lengths", []byte{0xfb, 0x83, 1}, 0, false, false},
		{"oversized frame", append([]byte{0xf8}, make([]byte, 1276)...), 0, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			samples, voiced, valid := opusInfo(tc.payload)
			if valid != tc.valid || valid && (samples != tc.samples || voiced != tc.voiced) {
				t.Fatalf("opusInfo(%x) = (%d, %v, %v), want (%d, %v, %v)", tc.payload, samples, voiced, valid, tc.samples, tc.voiced, tc.valid)
			}
		})
	}
}

func TestSelectorLayoutsStableUnderRTPJitter(t *testing.T) {
	for _, n := range []int{96, 150} {
		for _, shuffled := range []bool{false, true} {
			t.Run(fmt.Sprintf("voices=%d/shuffled=%t", n, shuffled), func(t *testing.T) {
				runJitter(t, selectionRoom(), n, shuffled)
			})
		}
	}
}

func runJitter(t *testing.T, r *room, n int, shuffled bool) {
	t.Helper()
	type peer struct {
		input       *input
		participant *ParticipantImpl
		packet      *buffer.ExtPacket
		pending     int
		mapped      [slotCount]string
		rx          int
	}
	type destination struct {
		peer *peer
		slot int
	}
	people := make([]peer, n)
	destinations := make(map[*output]destination, n*slotCount)
	for i := range people {
		id, level := i, 12+(i*7)%21
		if shuffled {
			id, level = (i*37+17)%n, 8+(i*11)%23
		}
		p := &people[i]
		user := fmt.Sprintf("u%03d", id)
		p.input = selectionInput(r, user)
		p.participant = selectionListener(user)
		p.packet = selectionPacket(t, selectionEpoch, byte(level), 1)
		p.packet.StreamGeneration = uint64(i + 1)
		p.packet.ExtSequenceNumber, p.packet.ExtTimestamp = 0, 0
		var outs [slotCount]*output
		for j := range outs {
			outs[j] = &output{}
			destinations[outs[j]] = destination{p, j}
		}
		r.outputs[p.participant] = outs
	}

	// Six initial voices, then all voices. Simulate 20 seconds after settling;
	// routing sentinels keep this independent of Pion and wall-clock scheduling.
	const ticks = 1000
	var changes, total int
	for tick := -150; tick < ticks; tick++ {
		now := selectionEpoch.Add(time.Duration(tick+150) * routeInterval)
		{
			r.rebuild(now)
			for i := range people {
				p := &people[i]
				var mapped [slotCount]string
				for j := range mapped {
					if in := r.source(j, p.input.author); in != nil {
						mapped[j] = in.author
					}
				}
				if mapped != p.mapped && tick >= 0 {
					changes++
				}
				p.mapped = mapped
			}
		}
		routes := *r.routing.Load()
		for i := range people {
			if tick < -100 && i > slotCount {
				continue
			}
			p := &people[i]
			p.pending++
			// Hold three to five packets, then release them in input order.
			if tick >= -100 && (tick+100+i*7)%31 < 3+i%3 {
				continue
			}
			for ; p.pending > 0; p.pending-- {
				p.packet.Arrival = now.UnixNano()
				p.packet.ExtSequenceNumber++
				p.packet.ExtTimestamp += 960
				if _, ok := p.input.accept(p.packet, 1); !ok {
					t.Fatal("ordered jitter packet rejected")
				}
				for _, out := range routes[p.input] {
					d, ok := destinations[out]
					if !ok {
						t.Fatal("route points outside the registered outputs")
					}
					if d.peer == p || d.peer.mapped[d.slot] != p.input.author {
						t.Fatalf("%s routed to %s slot %d mapped as %q", p.input.author, d.peer.input.author, d.slot, d.peer.mapped[d.slot])
					}
					if tick >= 0 {
						d.peer.rx++
					}
				}
			}
		}
	}
	for i := range people {
		p := &people[i]
		total += p.rx
		// Each edge of the measurement window can hold up to five frames.
		if p.rx < slotCount*(ticks-5) || p.rx > slotCount*(ticks+5) {
			t.Errorf("%s: %d routed RTP packets in 20 simulated seconds", p.input.author, p.rx)
		}
	}
	t.Logf("%d map changes, %.2f routed RTP packets/s per session", changes, float64(total)/float64(n*20))
	if changes != 0 {
		t.Errorf("%d personal map changes at constant levels", changes)
	}
}
