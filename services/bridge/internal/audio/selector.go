package audio

import (
	"time"

	"github.com/pion/rtp"
)

const slotCount = 5

const (
	speechHold  = 180 * time.Millisecond
	attackTime  = 40 * time.Millisecond
	releaseTime = 160 * time.Millisecond
	onsetDelay  = 120 * time.Millisecond
	levelLimit  = 65 // RFC 6464 dBov; the optional V bit is not a reliable gate.
)

type voice struct {
	lastPacket time.Time
	lastVoice  time.Time
	waitSince  time.Time
	priority   int // Previous selection, highest first; zero outside the six.
	score      float64
}

// selector has a single owner. Call top every 20–50 ms even when RTP stops:
// expiration is driven by time, not by the next arriving packet. There is no
// onset debounce. Only packets carry evidence of a change in level: a gap in
// RTP holds the last score until speechHold, while explicit silence decays it.
// Continuous speech overcomes the incumbent bonus within onsetDelay. At equal
// strength keep the primary five ahead of the reserve, then prefer the reserve
// to outsiders. Otherwise a tie at rank six changes almost every listener's map.
// Six candidates let a five-slot recipient exclude its own microphone.
// Prefer per-packet RFC 6464 to the SFU's quantized active speaker estimate.
// Without either, assign equal priority to non-DTX frames.
// This is an encoded-frame heuristic, not a substitute for decoded-signal VAD.
// A zero value is ready for use.
type selector struct {
	voices map[string]*voice
}

func (s *selector) push(user string, packet *rtp.Packet, levelID uint8, reported float32, now time.Time) {
	if user == "" || packet == nil || packet.PayloadType == 13 {
		return
	}
	_, speaking, valid := opusInfo(packet.Payload)
	if !valid {
		return
	}
	strength := float64(87) // Missing level: equivalent to -40 dBov, not full scale.
	if reported > 0 {
		// LiveKit rounds active levels up to multiples of 1/8. Prioritize
		// measured voices, but do not gate the onset on a delayed level event.
		strength = 95 + 32*float64(reported)
	}
	if levelID != 0 {
		if ext := packet.GetExtension(levelID); len(ext) == 1 {
			level := ext[0] & 0x7f
			speaking = speaking && level <= levelLimit
			strength = float64(127 - level)
		}
	}
	v := s.voices[user]
	if v != nil && now.Before(v.lastPacket) {
		return
	}
	if v == nil || now.Sub(v.lastVoice) >= speechHold {
		if !speaking {
			return
		}
		if v == nil {
			if s.voices == nil {
				s.voices = make(map[string]*voice)
			}
			v = new(voice)
			s.voices[user] = v
		}
		// A new talkspurt can arrive before the expiration tick. Start it
		// without the priority of the old one.
		*v = voice{lastPacket: now, lastVoice: now, waitSince: now, score: strength}
		return
	}
	target, window := float64(0), releaseTime
	if speaking {
		v.lastVoice = now
		target = strength
		if target > v.score {
			window = attackTime
		}
	}
	dt := now.Sub(v.lastPacket)
	v.score += (target - v.score) * float64(dt) / float64(window+dt)
	v.lastPacket = now
}

func (s *selector) remove(user string) {
	delete(s.voices, user)
}

type candidate struct {
	user     string
	score    int
	priority int
}

func (c candidate) ahead(other candidate) bool {
	if c.score != other.score {
		return c.score > other.score
	}
	if c.priority != other.priority {
		return c.priority > other.priority
	}
	return c.user < other.user
}

// candidate compares levels at RFC 6464 resolution and applies the same
// incumbent/onset policy to the primary selection and permission reserves.
func (v *voice) candidate(user string) candidate {
	c := candidate{user: user, score: int(v.score + 0.5), priority: v.priority}
	if v.priority == 0 {
		// A lone late packet cannot earn priority just by sitting in the map.
		const bonus = 6
		wait := max(time.Duration(0), min(v.lastVoice.Sub(v.waitSince), onsetDelay))
		c.score -= bonus - int(wait/(onsetDelay/bonus))
	}
	return c
}

func (s *selector) top(now time.Time) []string {
	var best [slotCount + 1]candidate
	n := 0
	for user, v := range s.voices {
		age := now.Sub(v.lastVoice)
		if age >= speechHold {
			// No activity is needed to evict a disconnected or permanently muted user.
			delete(s.voices, user)
			continue
		}
		if age < 0 {
			continue
		}
		c := v.candidate(user)
		if v.priority != 0 {
			v.priority = 0
			v.waitSince = now
		}
		at := n
		for at > 0 && c.ahead(best[at-1]) {
			at--
		}
		if at == len(best) {
			continue
		}
		if n < len(best) {
			n++
		}
		for i := n - 1; i > at; i-- {
			best[i] = best[i-1]
		}
		best[at] = c
	}
	if n == 0 {
		return nil
	}
	result := make([]string, n)
	for i := range result {
		result[i] = best[i].user
		s.voices[result[i]].priority = len(best) - i
	}
	return result
}

type layout [slotCount]string

// assign selects the first five distinct non-self candidates, retaining their
// current slots. Losing rank within the selected set never moves an audio track.
func (l *layout) assign(top []string, self string) bool {
	var selected [slotCount]string
	n := 0
	for _, user := range top {
		if user == "" || user == self {
			continue
		}
		duplicate := false
		for _, old := range selected[:n] {
			if user == old {
				duplicate = true
				break
			}
		}
		if !duplicate {
			selected[n] = user
			n++
			if n == slotCount {
				break
			}
		}
	}
	var next layout
	for i, old := range l {
		if old == "" {
			continue
		}
		for j, user := range selected[:n] {
			if user == old {
				next[i] = old
				selected[j] = ""
				break
			}
		}
	}
	for _, user := range selected[:n] {
		if user != "" {
			for i := range next {
				if next[i] == "" {
					next[i] = user
					break
				}
			}
		}
	}
	changed := next != *l
	*l = next
	return changed
}

type sourceID struct {
	user string
	ssrc uint32
}

type sourceClock struct {
	sequence  uint16
	timestamp uint32
	retired   bool
}

// timeline is one outgoing slot, not one input track. Source checkpoints reject
// replays even after A -> B -> A; retired SSRCs cannot take the slot back from a
// replacement publication. Its lifetime is that of the outgoing slot.
// RTP's signed half-range ordering applies (32768 packets / 2^31 samples).
// Preserve source loss and DTX gaps within an epoch; splice unrelated clocks
// using elapsed wall time and at least the previous packet's Opus duration.
// Output SSRC/PT are assigned by the publisher's binding; no input identifiers
// or extensions survive except the codec payload type. Payload is borrowed,
// never copied or mutated, and must remain valid until the caller sends it.
type timeline struct {
	sources  map[sourceID]sourceClock
	users    map[string]uint32
	current  sourceID
	started  bool
	sequence uint16
	stamp    uint32
	duration uint32
	last     time.Time
}

func (t *timeline) rewrite(user string, src *rtp.Packet, now time.Time) (rtp.Packet, bool) {
	if user == "" || src == nil || src.PayloadType == 13 {
		return rtp.Packet{}, false
	}
	duration, _, valid := opusInfo(src.Payload)
	if !valid || t.started && now.Before(t.last) {
		return rtp.Packet{}, false
	}
	id := sourceID{user: user, ssrc: src.SSRC}
	previous, known := t.sources[id]
	if known && (previous.retired || int16(src.SequenceNumber-previous.sequence) <= 0 || int32(src.Timestamp-previous.timestamp) <= 0) {
		return rtp.Packet{}, false
	}
	switching := !t.started || id != t.current
	if t.started {
		if switching {
			t.sequence++
			// Compute modulo 2^32 without overflowing a nanoseconds * 48000 product.
			gap := now.Sub(t.last)
			samples := uint64(gap/time.Second)*48000 + uint64(gap%time.Second)*48000/uint64(time.Second)
			if samples < uint64(t.duration) {
				samples = uint64(t.duration)
			}
			t.stamp += uint32(samples)
		} else {
			t.sequence += src.SequenceNumber - previous.sequence
			t.stamp += src.Timestamp - previous.timestamp
		}
	} else {
		t.sources = make(map[sourceID]sourceClock)
		t.users = make(map[string]uint32)
		t.started = true
	}
	if old, exists := t.users[user]; exists && old != src.SSRC {
		oldID := sourceID{user: user, ssrc: old}
		retired := t.sources[oldID]
		retired.retired = true
		t.sources[oldID] = retired
	}
	t.users[user] = src.SSRC
	t.sources[id] = sourceClock{sequence: src.SequenceNumber, timestamp: src.Timestamp}
	t.current, t.duration, t.last = id, duration, now
	return rtp.Packet{
		Header: rtp.Header{
			Version: 2, PayloadType: src.PayloadType,
			SequenceNumber: t.sequence, Timestamp: t.stamp,
			Marker: switching || src.Marker,
		},
		Payload: src.Payload,
	}, true
}

// opusInfo parses RFC 6716 packet framing without decoding or allocating.
// Empty / 1–2 byte encoded frames include real DTX and the common F8 FF FE
// comfort-noise packet. Padding is not audio and cannot make DTX look voiced.
// The result's duration always uses Opus's 48 kHz RTP clock, even for SILK.
func opusInfo(payload []byte) (samples uint32, voiced, valid bool) {
	if len(payload) == 0 {
		return 0, false, false
	}
	config := payload[0] >> 3
	var frame uint32
	switch {
	case config < 12:
		frame = [...]uint32{480, 960, 1920, 2880}[config&3]
	case config < 16:
		frame = 480 << (config & 1)
	default:
		frame = 120 << (config & 3)
	}
	body := payload[1:]
	count := 1
	vbr := false
	switch payload[0] & 3 {
	case 1:
		count = 2
	case 2:
		count, vbr = 2, true
	case 3:
		if len(body) == 0 {
			return 0, false, false
		}
		control := body[0]
		body = body[1:]
		count, vbr = int(control&63), control&128 != 0
		if control&64 != 0 {
			padding := 0
			for {
				if len(body) == 0 {
					return 0, false, false
				}
				p := body[0]
				body = body[1:]
				if p == 255 {
					padding += 254
				} else {
					padding += int(p)
					break
				}
			}
			if padding > len(body) {
				return 0, false, false
			}
			body = body[:len(body)-padding]
		}
	}
	if count == 0 || frame*uint32(count) > 5760 {
		return 0, false, false
	}
	if !vbr {
		if len(body)%count != 0 || len(body)/count > 1275 {
			return 0, false, false
		}
		voiced = len(body)/count > 2
	} else {
		// All length fields precede the frame data. Track their sum, not a
		// slice of frames, to avoid allocations on every incoming packet.
		total := 0
		for range count - 1 {
			if len(body) == 0 {
				return 0, false, false
			}
			size := int(body[0])
			body = body[1:]
			if size >= 252 {
				if len(body) == 0 {
					return 0, false, false
				}
				size += 4 * int(body[0])
				body = body[1:]
			}
			total += size
			voiced = voiced || size > 2
		}
		last := len(body) - total
		if last < 0 || last > 1275 {
			return 0, false, false
		}
		voiced = voiced || last > 2
	}
	return frame * uint32(count), voiced, true
}
