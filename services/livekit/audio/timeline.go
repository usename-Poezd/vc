package audio

import (
	"time"

	"github.com/pion/rtp"
)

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
