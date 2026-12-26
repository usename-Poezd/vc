package audio

import (
	"reflect"
	"testing"
	"time"

	"github.com/pion/rtp"
)

func voicePacket(sequence uint16, timestamp uint32, ssrc uint32) *rtp.Packet {
	return &rtp.Packet{
		Header:  rtp.Header{Version: 2, PayloadType: 111, SequenceNumber: sequence, Timestamp: timestamp, SSRC: ssrc},
		Payload: []byte{0xf8, 0x80, 0x01, 0x02, 0x03}, // One 20 ms CELT frame.
	}
}

func withLevel(t *testing.T, level byte, id uint8) *rtp.Packet {
	t.Helper()
	packet := voicePacket(1, 960, 42)
	if err := packet.SetExtension(id, []byte{level}); err != nil {
		t.Fatal(err)
	}
	return packet
}

func TestSelectorUsesNegotiatedLevelAndDoesNotRequireVBit(t *testing.T) {
	var s selector
	now := time.Time{} // All state, including timestamps, really supports zero values.
	s.push("loud", withLevel(t, 12, 4), 4, 0, now)
	s.push("quiet", withLevel(t, 50|0x80, 4), 4, 0, now)
	s.push("silent", withLevel(t, 127|0x80, 4), 4, 0, now)
	s.push("noise", withLevel(t, 66, 4), 4, 0, now)
	s.push("", voicePacket(1, 0, 0), 0, 0, now)
	s.push("nil", nil, 0, 0, now)
	if got := s.top(now); !reflect.DeepEqual(got, []string{"loud", "quiet"}) {
		t.Fatalf("RFC 6464 ranking: %v", got)
	}
	// The same extension number from another PeerConnection must not be used.
	s.push("missing-extension", withLevel(t, 127, 2), 4, 0, now)
	if got := s.top(now); !reflect.DeepEqual(got, []string{"loud", "missing-extension", "quiet"}) {
		t.Fatalf("negotiated ID and fallback ranking: %v", got)
	}
}

func TestSelectorFallbackRejectsDTXAndComfortNoise(t *testing.T) {
	var s selector
	now := time.Unix(1, 0)
	for _, payload := range [][]byte{
		nil,
		{0xf8},                         // Empty Opus frame, real DTX.
		{0xf8, 0x01},                   // Very small SILK/CELT DTX frames.
		{0xf8, 0xff, 0xfe},             // Common symbolic comfort-noise packet.
		{0xf9, 0xff, 0xfe, 0xff, 0xfe}, // Two comfort-noise frames.
		{0xfb, 0x42, 5, 0xff, 0xfe, 0xff, 0xfe, 0, 0, 0, 0, 0}, // Padded comfort noise.
	} {
		packet := withLevel(t, 1|0x80, 1)
		packet.Payload = payload
		s.push("noise", packet, 1, 0, now)
		if got := s.top(now); len(got) != 0 {
			t.Fatalf("DTX %x selected as speech: %v", payload, got)
		}
	}
	packet := voicePacket(1, 960, 5)
	packet.PayloadType = 13 // RFC 3389 CN is not Opus speech.
	s.push("cn", packet, 0, 0, now)
	packet.PayloadType = 111
	s.push("speech", packet, 0, 0, now)
	if got := s.top(now); !reflect.DeepEqual(got, []string{"speech"}) {
		t.Fatalf("extension-free speech: %v", got)
	}
}

func TestSelectorShortPauseLongPauseRemovalAndRestart(t *testing.T) {
	var s selector
	now := time.Unix(10, 0)
	s.push("speaker", voicePacket(1, 0, 1), 0, 0, now)
	silence := withLevel(t, 127, 1)
	s.push("speaker", silence, 1, 0, now.Add(20*time.Millisecond))
	if got := s.top(now.Add(100 * time.Millisecond)); !reflect.DeepEqual(got, []string{"speaker"}) {
		t.Fatalf("short pause lost its slot: %v", got)
	}
	// Continued silence is not activity, and lack of packets needs no callback.
	s.push("speaker", silence, 1, 0, now.Add(170*time.Millisecond))
	if got := s.top(now.Add(speechHold)); len(got) != 0 {
		t.Fatalf("silent source stuck: %v", got)
	}
	if len(s.voices) != 0 {
		t.Fatal("inactive source retained indefinitely")
	}
	s.push("speaker", voicePacket(2, 960, 1), 0, 0, now.Add(time.Second))
	if got := s.top(now.Add(time.Second)); !reflect.DeepEqual(got, []string{"speaker"}) {
		t.Fatalf("resumed speech was debounced: %v", got)
	}
	s.remove("speaker")
	s.remove("unknown")
	if got := s.top(now.Add(time.Second)); len(got) != 0 {
		t.Fatalf("removed source survives: %v", got)
	}
}

func TestSelectorKeepsPrimaryAndReserveOnTies(t *testing.T) {
	var s selector
	now := time.Unix(1, 0)
	level := withLevel(t, 30, 1)
	primary := []string{"b", "c", "d", "e", "f"}
	for _, user := range primary {
		s.push(user, level, 1, 0, now)
	}
	s.top(now)
	// Both later arrivals sort before the incumbents by ID. Waiting should
	// neither promote the reserve into the five nor evict it on a tie.
	s.push("a", level, 1, 0, now)
	s.top(now)
	s.push("0", level, 1, 0, now)
	at := now.Add(onsetDelay)
	for _, user := range []string{"0", "a", "b", "c", "d", "e", "f"} {
		s.push(user, level, 1, 0, at)
	}
	want := []string{"b", "c", "d", "e", "f", "a"}
	if got := s.top(at); !reflect.DeepEqual(got, want) {
		t.Fatalf("tie changed the primary five or the reserve: %v", got)
	}
	s.remove("b")
	if got := s.top(at); !reflect.DeepEqual(got, []string{"c", "d", "e", "f", "a", "0"}) {
		t.Fatalf("muting did not immediately free the slot: %v", got)
	}
}

func TestSelectorDistinguishesMissingRTPFromSilence(t *testing.T) {
	var s selector
	now := time.Unix(1, 0)
	level := withLevel(t, 30, 1)
	for _, user := range []string{"a", "b", "c", "d", "e", "f"} {
		s.push(user, level, 1, 0, now)
	}
	s.top(now)
	// A single slightly louder packet must not win by aging in the queue.
	s.push("g", withLevel(t, 29, 1), 1, 0, now)
	at := now.Add(onsetDelay)
	for _, user := range []string{"b", "c", "d", "e", "f"} {
		s.push(user, level, 1, 0, at)
	}
	if got := s.top(at); !reflect.DeepEqual(got, []string{"a", "b", "c", "d", "e", "f"}) {
		t.Fatalf("missing RTP changed the selection: %v", got)
	}
	s.push("a", withLevel(t, 127, 1), 1, 0, at)
	if got := s.top(at); len(got) < slotCount || got[slotCount-1] != "f" {
		t.Fatalf("explicit silence did not yield to speech: %v", got)
	}
}

func TestSelectorRestartBeforeExpirationTickLosesPriority(t *testing.T) {
	var s selector
	now := time.Unix(1, 0)
	level := withLevel(t, 30, 1)
	s.push("a", level, 1, 0, now)
	s.top(now)
	for _, user := range []string{"b", "c", "d", "e", "f", "g"} {
		s.push(user, level, 1, 0, now)
		s.push(user, level, 1, 0, now.Add(onsetDelay))
		s.push(user, level, 1, 0, now.Add(speechHold))
	}
	s.push("a", level, 1, 0, now.Add(speechHold))
	if got := s.top(now.Add(speechHold)); !reflect.DeepEqual(got, []string{"b", "c", "d", "e", "f", "g"}) {
		t.Fatalf("resumed voice inherited an expired rank: %v", got)
	}
}

func TestSelectorHysteresisAndBoundedLoudOnset(t *testing.T) {
	var s selector
	now := time.Unix(1, 0)
	for _, user := range []string{"a", "b", "c", "d", "e", "f"} {
		s.push(user, withLevel(t, 35, 1), 1, 0, now)
	}
	want := []string{"a", "b", "c", "d", "e", "f"}
	if got := s.top(now); !reflect.DeepEqual(got, want) {
		t.Fatalf("stable tie ordering: %v", got)
	}
	s.push("new", withLevel(t, 33, 1), 1, 0, now)
	if got := s.top(now); !reflect.DeepEqual(got, want) {
		t.Fatalf("2 dB jitter evicted an incumbent: %v", got)
	}
	// A genuinely louder onset must enter promptly, not wait for a long dwell.
	s.push("new", withLevel(t, 0, 1), 1, 0, now.Add(20*time.Millisecond))
	got := s.top(now.Add(20 * time.Millisecond))
	if len(got) != slotCount+1 || got[0] != "new" {
		t.Fatalf("strong onset delayed: %v", got)
	}
	// An old callback cannot revive speech or change its level.
	s.push("new", withLevel(t, 127, 1), 1, 0, now.Add(-time.Second))
	if got := s.top(now.Add(20 * time.Millisecond)); got[0] != "new" {
		t.Fatalf("late sample changed ranking: %v", got)
	}
	if got := s.top(now.Add(time.Second)); len(got) != 0 {
		t.Fatalf("disconnected speakers stuck: %v", got)
	}
}

func TestSelectorHysteresisCannotStarveMarginallyLouderSpeech(t *testing.T) {
	var s selector
	now := time.Unix(1, 0)
	users := []string{"a", "b", "c", "d", "e", "f"}
	for _, user := range users {
		s.push(user, withLevel(t, 35, 1), 1, 0, now)
	}
	s.top(now)
	s.push("new", withLevel(t, 34, 1), 1, 0, now)
	if got := s.top(now); got[0] == "new" {
		t.Fatalf("marginal onset bypassed hysteresis: %v", got)
	}
	for tick := range 6 {
		at := now.Add(time.Duration(tick+1) * 20 * time.Millisecond)
		for _, user := range users {
			s.push(user, withLevel(t, 35, 1), 1, 0, at)
		}
		s.push("new", withLevel(t, 34, 1), 1, 0, at)
		got := s.top(at)
		if tick == 5 && got[0] != "new" {
			t.Fatalf("incumbent bonus starved a louder source after %v: %v", onsetDelay, got)
		}
	}
}

func TestLayoutExcludesSelfDeduplicatesAndKeepsSlots(t *testing.T) {
	var l layout
	if !l.assign([]string{"self", "a", "a", "", "b", "c", "d", "e", "f"}, "self") {
		t.Fatal("initial assignment not reported")
	}
	if want := (layout{"a", "b", "c", "d", "e"}); l != want {
		t.Fatalf("personal layout: %v, want %v", l, want)
	}
	if l.assign([]string{"e", "d", "c", "b", "a", "self"}, "self") {
		t.Fatal("ranking changes moved selected sources between slots")
	}
	if !l.assign([]string{"self", "e", "c", "b", "f"}, "self") {
		t.Fatal("replacement not reported")
	}
	if want := (layout{"f", "b", "c", "", "e"}); l != want {
		t.Fatalf("survivors moved during replacement: %v", l)
	}
	if !l.assign([]string{"self"}, "self") || l != (layout{}) {
		t.Fatalf("empty personal set failed to clear: %v", l)
	}
	if l.assign(nil, "self") {
		t.Fatal("unchanged empty layout reported a change")
	}
}

func TestLayoutUsesSixthRankedSourceForSelf(t *testing.T) {
	var s selector
	now := time.Unix(1, 0)
	for _, user := range []string{"self", "a", "b", "c", "d", "e", "f"} {
		level := byte(30)
		if user == "self" {
			level = 1
		}
		s.push(user, withLevel(t, level, 1), 1, 0, now)
	}
	var l layout
	l.assign(s.top(now), "self")
	if want := (layout{"a", "b", "c", "d", "e"}); l != want {
		t.Fatalf("sixth candidate not used: %v", l)
	}
}

func TestTimelineWrapLossReorderingDTXAndSpeakerChanges(t *testing.T) {
	var clock timeline
	base := time.Unix(1, 0)
	type step struct {
		user   string
		ssrc   uint32
		seq    uint16
		ts     uint32
		ms     int
		accept bool
		outSeq uint16
		outTS  uint32
		marker bool
	}
	for i, st := range []step{
		{"a", 1, 65534, 0xfffffc40, 0, true, 0, 0, true},
		{"a", 1, 65535, 0, 20, true, 1, 960, false},
		{"a", 1, 1, 1920, 60, true, 3, 2880, false},  // One lost packet, both input clocks wrapped.
		{"a", 1, 0, 960, 65, false, 0, 0, false},     // Reordered packet.
		{"a", 1, 1, 1920, 70, false, 0, 0, false},    // Duplicate.
		{"a", 1, 2, 6720, 160, true, 4, 7680, false}, // DTX: timestamp gap without sequence loss.
		{"b", 2, 100, 30000, 200, true, 5, 9600, true},
		{"b", 2, 101, 30960, 220, true, 6, 10560, false},
		{"a", 1, 2, 6720, 230, false, 0, 0, false}, // Duplicate after another speaker, not a new epoch.
		{"a", 1, 3, 7680, 240, true, 7, 11520, true},
		{"a", 3, 60000, 123, 260, true, 8, 12480, true}, // Same user, replacement SSRC.
		{"a", 1, 4, 8640, 270, false, 0, 0, false},      // Delayed retired SSRC cannot take the slot back.
		{"a", 3, 60001, 1083, 280, true, 9, 13440, false},
	} {
		packet, ok := clock.rewrite(st.user, voicePacket(st.seq, st.ts, st.ssrc), base.Add(time.Duration(st.ms)*time.Millisecond))
		if ok != st.accept {
			t.Fatalf("step %d: accepted %v, want %v", i, ok, st.accept)
		}
		if ok && (packet.SequenceNumber != st.outSeq || packet.Timestamp != st.outTS || packet.Marker != st.marker) {
			t.Fatalf("step %d: seq=%d ts=%d marker=%v, want %d/%d/%v", i, packet.SequenceNumber, packet.Timestamp, packet.Marker, st.outSeq, st.outTS, st.marker)
		}
	}
}

func TestTimelineOwnOutputWrapAndDifferentUserSameSSRC(t *testing.T) {
	var clock timeline
	now := time.Unix(1, 0)
	clock.rewrite("a", voicePacket(10, 10000, 1), now)
	clock.sequence, clock.stamp = 65535, 0xfffffc40
	packet, ok := clock.rewrite("a", voicePacket(11, 10960, 1), now.Add(20*time.Millisecond))
	if !ok || packet.SequenceNumber != 0 || packet.Timestamp != 0 {
		t.Fatalf("output clock did not wrap naturally: %+v, %v", packet.Header, ok)
	}
	packet, ok = clock.rewrite("b", voicePacket(1, 123, 1), now.Add(40*time.Millisecond))
	if !ok || packet.SequenceNumber != 1 || packet.Timestamp != 960 || !packet.Marker {
		t.Fatalf("same SSRC from a different user reused input clock: %+v, %v", packet.Header, ok)
	}
}

func TestTimelineUsesOpusDurationAndWallClockAtSplice(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload []byte
		gap     time.Duration
		want    uint32
	}{
		{"SILK 60 ms short wall gap", []byte{0x18, 1, 2, 3}, 5 * time.Millisecond, 2880},
		{"CELT 2.5 ms", []byte{0x80, 1, 2, 3}, time.Millisecond, 120},
		{"two CELT frames", []byte{0xf9, 1, 2, 3, 4, 5, 6}, time.Millisecond, 1920},
		{"DTX wall gap", []byte{0xf8, 0xff, 0xfe}, time.Second, 48000},
		{"long wall gap modulo timestamp", []byte{0xf8, 1, 2, 3}, 25 * time.Hour, uint32(uint64(25*60*60*48000) % (1 << 32))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var clock timeline
			now := time.Unix(1, 0)
			first := voicePacket(1, 960, 1)
			first.Payload = tc.payload
			if _, ok := clock.rewrite("a", first, now); !ok {
				t.Fatal("valid Opus packet rejected")
			}
			packet, ok := clock.rewrite("b", voicePacket(20, 200000, 2), now.Add(tc.gap))
			if !ok || packet.Timestamp != tc.want || packet.SequenceNumber != 1 || !packet.Marker {
				t.Fatalf("splice: %+v, %v; want ts=%d", packet.Header, ok, tc.want)
			}
		})
	}
}

func TestTimelineStripsTransportStateAndBorrowsPayload(t *testing.T) {
	var clock timeline
	src := voicePacket(13, 984, 456)
	src.Padding, src.Header.PaddingSize, src.PaddingSize = true, 7, 7
	src.CSRC = []uint32{1, 2}
	src.PayloadOffset = 28
	src.Raw = []byte{1, 2, 3}
	if err := src.SetExtension(3, []byte{99}); err != nil {
		t.Fatal(err)
	}
	before := src.Clone()
	before.Raw = append([]byte(nil), src.Raw...) // Pion Clone intentionally omits deprecated Raw.
	packet, ok := clock.rewrite("a", src, time.Time{})
	if !ok {
		t.Fatal("valid packet rejected")
	}
	if packet.SSRC != 0 || len(packet.CSRC) != 0 || packet.Extension || packet.ExtensionProfile != 0 || len(packet.Extensions) != 0 || packet.Padding || packet.Header.PaddingSize != 0 || packet.PaddingSize != 0 || packet.PayloadOffset != 0 || packet.Raw != nil {
		t.Fatalf("input transport state leaked: %+v", packet)
	}
	if packet.PayloadType != src.PayloadType || packet.Version != 2 || !packet.Marker {
		t.Fatalf("invalid output header: %+v", packet.Header)
	}
	if &packet.Payload[0] != &src.Payload[0] {
		t.Fatal("shared encoded payload was copied")
	}
	if !reflect.DeepEqual(src, before) {
		t.Fatal("input packet or shared backing storage was mutated")
	}
}

func TestTimelineRejectsBadPacketsWithoutAdvancingClock(t *testing.T) {
	var clock timeline
	now := time.Unix(1, 0)
	for _, packet := range []*rtp.Packet{nil, {}, {Payload: []byte{0xfb, 0}}} {
		if _, ok := clock.rewrite("a", packet, now); ok {
			t.Fatal("bad first packet accepted")
		}
	}
	if _, ok := clock.rewrite("", voicePacket(1, 0, 1), now); ok {
		t.Fatal("anonymous source accepted")
	}
	clock.rewrite("a", voicePacket(1, 0, 1), now)
	if _, ok := clock.rewrite("a", voicePacket(2, 960, 1), now.Add(-time.Second)); ok {
		t.Fatal("backward clock accepted")
	}
	if _, ok := clock.rewrite("a", voicePacket(2, 0, 1), now.Add(20*time.Millisecond)); ok {
		t.Fatal("same-timestamp replay accepted")
	}
	if _, ok := clock.rewrite("a", voicePacket(2, 0xfffffc40, 1), now.Add(20*time.Millisecond)); ok {
		t.Fatal("backward source timestamp accepted")
	}
	packet, ok := clock.rewrite("a", voicePacket(2, 960, 1), now.Add(20*time.Millisecond))
	if !ok || packet.SequenceNumber != 1 || packet.Timestamp != 960 {
		t.Fatalf("rejected packet advanced clock: %+v, %v", packet.Header, ok)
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
