package audio

import (
	"time"

	"github.com/pion/rtp"
)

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
// Use per-packet RFC 6464 levels when present; otherwise assign equal priority
// to non-DTX frames.
// This is an encoded-frame heuristic, not a substitute for decoded-signal VAD.
// A zero value is ready for use.
type selector struct {
	voices map[string]*voice
}

func (s *selector) push(user string, packet *rtp.Packet, levelID uint8, now time.Time) {
	if user == "" || packet == nil || packet.PayloadType == 13 {
		return
	}
	_, speaking, valid := opusInfo(packet.Payload)
	if !valid {
		return
	}
	strength := float64(87) // Missing level: equivalent to -40 dBov, not full scale.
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
