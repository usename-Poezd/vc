package audio

import (
	"slices"
	"testing"
	"time"

	"github.com/pion/rtp"
)

func withLevel(t *testing.T, level byte, id uint8) *rtp.Packet {
	t.Helper()
	packet := routerPacket(1, 'v')
	if err := packet.SetExtension(id, []byte{level}); err != nil {
		t.Fatal(err)
	}
	return packet
}

func speak(t *testing.T, r *Room, level byte, users ...string) {
	t.Helper()
	for _, user := range users {
		s := r.sources[user]
		if s == nil {
			s = r.AddSource(user, nil)
		}
		seq := s.sequence + 1
		s.Push(withLevel(t, level, 1), 1, seq, seq*960, 1)
	}
}

func expectRank(t *testing.T, r *Room, want ...string) {
	t.Helper()
	r.update()
	var got []string
	for _, c := range r.top[:] {
		if c.source != nil {
			got = append(got, c.source.user)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("ranking: %v, want %v", got, want)
	}
}

func TestSelectorUsesNegotiatedLevelAndDoesNotRequireVBit(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		speak(t, r, 12, "loud")
		speak(t, r, 50|0x80, "quiet")
		speak(t, r, 127|0x80, "silent")
		speak(t, r, 66, "noise")
		speak(t, r, 0, "")
		r.AddSource("nil", nil).Push(nil, 0, 1, 960, 1)
		expectRank(t, r, "loud", "quiet")
		r.AddSource("missing-extension", nil).Push(withLevel(t, 127, 2), 4, 1, 960, 1)
		expectRank(t, r, "loud", "missing-extension", "quiet")
	})
}

func TestSelectorFallbackRejectsDTXAndComfortNoise(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		s := r.AddSource("noise", nil)
		for i, payload := range [][]byte{
			nil, {0xf8}, {0xf8, 1}, {0xf8, 0xff, 0xfe}, {0xf9, 0xff, 0xfe, 0xff, 0xfe},
			{0xfb, 0x42, 5, 0xff, 0xfe, 0xff, 0xfe, 0, 0, 0, 0, 0},
		} {
			packet := withLevel(t, 1|0x80, 1)
			packet.Payload = payload
			s.Push(packet, 1, uint64(i), uint64(i)*960, 1)
			expectRank(t, r)
		}
		packet := routerPacket(1, 'v')
		packet.PayloadType = 13
		r.AddSource("cn", nil).Push(packet, 0, 1, 960, 1)
		push(r.AddSource("speech", nil), 1, 's')
		expectRank(t, r, "speech")
	})
}

func TestSelectorShortPauseLongPauseRemovalAndRestart(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		speak(t, r, 30, "speaker")
		time.Sleep(20 * time.Millisecond)
		speak(t, r, 127, "speaker")
		time.Sleep(80 * time.Millisecond)
		expectRank(t, r, "speaker")
		time.Sleep(70 * time.Millisecond)
		speak(t, r, 127, "speaker")
		time.Sleep(10 * time.Millisecond)
		expectRank(t, r)
		speak(t, r, 30, "speaker")
		expectRank(t, r, "speaker")
		r.sources["speaker"].Close()
		expectRank(t, r)
	})
}

func TestSelectorKeepsPrimaryAndReserveOnTies(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		speak(t, r, 30, "b", "c", "d", "e", "f")
		r.update()
		speak(t, r, 30, "a")
		r.update()
		speak(t, r, 30, "0")
		time.Sleep(onsetDelay)
		speak(t, r, 30, "0", "a", "b", "c", "d", "e", "f")
		expectRank(t, r, "b", "c", "d", "e", "f", "a")
		r.sources["b"].Mute(true)
		expectRank(t, r, "c", "d", "e", "f", "a", "0")
	})
}

func TestSelectorDistinguishesMissingRTPFromSilence(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		speak(t, r, 30, "a", "b", "c", "d", "e", "f")
		r.update()
		speak(t, r, 29, "g")
		time.Sleep(onsetDelay)
		speak(t, r, 30, "b", "c", "d", "e", "f")
		expectRank(t, r, "a", "b", "c", "d", "e", "f")
		speak(t, r, 127, "a")
		expectRank(t, r, "b", "c", "d", "e", "f", "g")
	})
}

func TestSelectorRestartBeforeExpirationTickLosesPriority(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		speak(t, r, 30, "a")
		r.update()
		others := []string{"b", "c", "d", "e", "f", "g"}
		speak(t, r, 30, others...)
		time.Sleep(onsetDelay)
		speak(t, r, 30, others...)
		time.Sleep(speechHold - onsetDelay)
		speak(t, r, 30, others...)
		speak(t, r, 30, "a")
		expectRank(t, r, others...)
	})
}

func TestSelectorStreamRestartKeepsPriorityUntilSpeechHold(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		speak(t, r, 30, "z")
		r.update()
		others := []string{"a", "b", "c", "d", "e", "f"}
		speak(t, r, 30, others...)
		time.Sleep(onsetDelay)
		speak(t, r, 30, others...)
		s := r.sources["z"]
		s.Push(withLevel(t, 30, 1), 1, 0, 0, 2)
		expectRank(t, r, "z", "a", "b", "c", "d", "e")
		time.Sleep(speechHold - time.Millisecond)
		speak(t, r, 30, others...)
		expectRank(t, r, "z", "a", "b", "c", "d", "e")
		time.Sleep(time.Millisecond)
		expectRank(t, r, others...)
	})
}

func TestSelectorHysteresisAndBoundedLoudOnset(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		users := []string{"a", "b", "c", "d", "e", "f"}
		speak(t, r, 35, users...)
		expectRank(t, r, users...)
		speak(t, r, 33, "new")
		expectRank(t, r, users...)
		time.Sleep(20 * time.Millisecond)
		speak(t, r, 0, "new")
		expectRank(t, r, "new", "a", "b", "c", "d", "e")
		r.sources["new"].Push(withLevel(t, 127, 1), 1, 1, 960, 1)
		expectRank(t, r, "new", "a", "b", "c", "d", "e")
		time.Sleep(time.Second)
		expectRank(t, r)
	})
}

func TestSelectorHysteresisCannotStarveMarginallyLouderSpeech(t *testing.T) {
	withRoom(t, func(t *testing.T, r *Room) {
		users := []string{"a", "b", "c", "d", "e", "f"}
		speak(t, r, 35, users...)
		r.update()
		speak(t, r, 34, "new")
		expectRank(t, r, users...)
		for tick := range 6 {
			time.Sleep(20 * time.Millisecond)
			speak(t, r, 35, users...)
			speak(t, r, 34, "new")
			if tick < 5 {
				expectRank(t, r, users...)
			} else {
				expectRank(t, r, "new", "a", "b", "c", "d", "e")
			}
		}
	})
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
			var clock timeline
			var out rtp.Packet
			now := time.Unix(1, 0)
			duration, _, _ := opusInfo(tc.payload)
			b := &packetBuffer{payload: tc.payload, duration: duration, at: now}
			if !clock.rewrite(&assignment{}, b, &out) || &out.Payload[0] != &tc.payload[0] {
				t.Fatal("first packet rejected or payload copied")
			}
			b.at = now.Add(tc.gap)
			if !clock.rewrite(&assignment{}, b, &out) || out.Timestamp != uint32(tc.want) || clock.timestamp != tc.want || out.SequenceNumber != 1 || !out.Marker {
				t.Fatalf("splice: %+v, ext=%d; want ts=%d", out.Header, clock.timestamp, tc.want)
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
