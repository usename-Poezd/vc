package audio

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/rtp"
)

type sourceRoutes struct{ entries []route }

// Source is one publication. A newer publication of the same provenance retires
// its predecessor permanently; a local publication takes precedence over bridge
// copies. Sources of the same author can never occupy two slots.
type Source struct {
	room     *Room
	user     string
	key      string
	id       uint64
	local    bool
	allowed  func(string) bool
	closed   atomic.Bool
	muted    atomic.Bool
	epoch    atomic.Uint64
	routes   atomic.Pointer[sourceRoutes]
	mu       sync.Mutex
	levels   selector
	started  bool
	ssrc     uint32
	sequence uint16
	stamp    uint32
	retired  map[uint32]struct{}
}

type packetBuffer struct {
	refs   atomic.Int32
	packet rtp.Packet
	data   []byte
}

var packetBuffers = sync.Pool{New: func() any { return new(packetBuffer) }}

func (b *packetBuffer) release() {
	if b.refs.Add(-1) == 0 {
		b.packet = rtp.Packet{}
		packetBuffers.Put(b)
	}
}

func (s *Source) Close() {
	if s.closed.Swap(true) {
		return
	}
	s.epoch.Add(1)
	s.routes.Store(nil)
	r := s.room
	r.mu.Lock()
	delete(r.sources, s)
	if !r.closed {
		r.rebuildLocked(time.Now())
	}
	r.mu.Unlock()
}

func (s *Source) Mute(muted bool) {
	s.mu.Lock()
	if s.closed.Load() || s.muted.Load() == muted {
		s.mu.Unlock()
		return
	}
	s.muted.Store(muted)
	s.epoch.Add(1)
	s.levels = selector{}
	s.mu.Unlock()
	r := s.room
	r.mu.Lock()
	if !r.closed {
		r.rebuildLocked(time.Now())
	}
	r.mu.Unlock()
}

// Push borrows packet only for this call. One pooled payload copy is shared by
// all destinations; no copy is made when this source has no enabled outputs.
// Queue overflow drops the new packet, and stale queued packets have a TTL.
func (s *Source) Push(packet *rtp.Packet, levelID uint8) {
	if packet == nil || packet.PayloadType == 13 || s.closed.Load() || s.muted.Load() {
		return
	}
	if _, _, valid := opusInfo(packet.Payload); !valid {
		return
	}
	now := time.Now()
	s.mu.Lock()
	if s.closed.Load() || s.muted.Load() {
		s.mu.Unlock()
		return
	}
	if s.started {
		if s.ssrc != packet.SSRC {
			if _, retired := s.retired[packet.SSRC]; retired {
				s.mu.Unlock()
				return
			}
			if s.retired == nil {
				s.retired = make(map[uint32]struct{})
			}
			s.retired[s.ssrc] = struct{}{}
			s.epoch.Add(1)
		} else if int16(packet.SequenceNumber-s.sequence) <= 0 || int32(packet.Timestamp-s.stamp) <= 0 {
			s.mu.Unlock()
			return
		}
	}
	s.started, s.ssrc, s.sequence, s.stamp = true, packet.SSRC, packet.SequenceNumber, packet.Timestamp
	s.levels.push(s.user, packet, levelID, now)
	epoch := s.epoch.Load()
	routes := s.routes.Load()
	s.mu.Unlock()
	if routes == nil || len(routes.entries) == 0 {
		return
	}
	b := packetBuffers.Get().(*packetBuffer)
	b.data = append(b.data[:0], packet.Payload...)
	b.packet = rtp.Packet{
		Header: rtp.Header{
			Version: 2, PayloadType: packet.PayloadType, Marker: packet.Marker,
			SSRC: packet.SSRC, SequenceNumber: packet.SequenceNumber, Timestamp: packet.Timestamp,
		},
		Payload: b.data,
	}
	b.refs.Store(int32(len(routes.entries) + 1))
	for _, destination := range routes.entries {
		q := queuedPacket{buffer: b, source: s, epoch: epoch, index: destination.index, generation: destination.generation, at: now}
		if !destination.listener.enqueue(q) {
			b.release()
		}
	}
	b.release()
}

func (s *Source) permits(self string) bool {
	return s.user != self && !s.closed.Load() && !s.muted.Load() && (s.allowed == nil || s.allowed(self))
}
