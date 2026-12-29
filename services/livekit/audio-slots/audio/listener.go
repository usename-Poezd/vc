package audio

import (
	"sync"
	"sync/atomic"
	"time"
	"weak"

	"github.com/pion/rtp"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	packetTTL   = 100 * time.Millisecond
	packetQueue = 32
)

// Назначение неизменно. Очередь и маршруты ссылаются на тот же объект, что и слот.
type assignment struct {
	source   *Source
	listener *Listener
	index    int
	enabled  bool
}

type listenerView [SlotCount]*assignment

type Listener struct {
	room    *Room
	self    string
	write   func(int, *rtp.Packet, uint64, uint64)
	sendMap func([SlotCount]string)
	view    atomic.Pointer[listenerView] // nil после закрытия

	// Настройки и уведомления карты защищены Room.mu.
	enabled             [SlotCount]bool
	maps                chan struct{}
	mapsReady, forceMap bool

	mu          sync.Mutex
	pending     sync.Cond
	queue       [packetQueue]queuedPacket
	head, count int
	dropped     atomic.Uint64
}

type queuedPacket struct {
	slot   *assignment
	buffer *packetBuffer
}

var queueDrops = promauto.NewCounter(prometheus.CounterOpts{
	Name: "livekit_audio_slot_queue_drops_total",
	Help: "Oldest RTP packets evicted from full personal audio queues.",
})

func (l *Listener) Close() {
	r := l.room
	r.mu.Lock()
	defer r.mu.Unlock()
	if view := l.view.Load(); view != nil {
		l.closeLocked()
		delete(r.listeners, l)
		for _, slot := range view {
			if slot != nil && slot.enabled && l.write != nil {
				r.routesLocked()
				break
			}
		}
	}
}

func (l *Listener) closeLocked() {
	l.mu.Lock()
	l.view.Store(nil)
	for l.count != 0 {
		l.popLocked().buffer.release()
	}
	l.pending.Signal()
	l.mu.Unlock()
	close(l.maps)
}

// Enable применяет весь снимок подписок без пересчёта рейтинга и смены авторов.
func (l *Listener) Enable(enabled [SlotCount]bool) {
	r := l.room
	r.mu.Lock()
	defer r.mu.Unlock()
	view := l.view.Load()
	if view == nil || l.enabled == enabled {
		return
	}
	l.enabled = enabled
	next := *view
	for i, slot := range view {
		if slot != nil && slot.enabled != enabled[i] {
			next[i] = &assignment{source: slot.source, listener: l, index: i, enabled: enabled[i]}
		}
	}
	if next != *view {
		l.view.Store(&next)
		r.routesLocked()
	}
}

// Refresh открывает отправку карт при готовности транспорта. При восстановлении
// соединения повторно отправляет актуальную карту, даже если она не менялась.
func (l *Listener) Refresh() {
	l.room.mu.Lock()
	defer l.room.mu.Unlock()
	if l.view.Load() != nil {
		l.mapsReady, l.forceMap = true, true
		l.signalMapLocked()
	}
}

func (l *Listener) signalMapLocked() {
	if l.mapsReady && l.sendMap != nil {
		select {
		case l.maps <- struct{}{}:
		default:
		}
	}
}

func (l *Listener) runMaps() {
	var last [SlotCount]string
	for range l.maps {
		l.room.mu.Lock()
		force := l.forceMap
		l.forceMap = false
		view := l.view.Load()
		l.room.mu.Unlock()
		if view == nil {
			return
		}
		var users [SlotCount]string
		for i, slot := range view {
			if slot != nil && slot.source.permits(l.self) {
				users[i] = slot.source.user
			}
		}
		if force || users != last {
			last = users
			l.sendMap(users)
		}
	}
}

// Dropped возвращает число пакетов, вытесненных из полной очереди.
func (l *Listener) Dropped() uint64 { return l.dropped.Load() }

func (l *Listener) enqueue(q queuedPacket) {
	l.mu.Lock()
	defer l.mu.Unlock()
	view := l.view.Load()
	if view == nil || view[q.slot.index] != q.slot {
		q.buffer.release()
		return
	}
	if l.count == len(l.queue) {
		l.popLocked().buffer.release()
		l.dropped.Add(1)
		queueDrops.Inc()
	}
	l.queue[(l.head+l.count)%len(l.queue)] = q
	l.count++
	if l.count == 1 {
		l.pending.Signal()
	}
}

func (l *Listener) popLocked() queuedPacket {
	q := l.queue[l.head]
	l.queue[l.head] = queuedPacket{}
	l.head = (l.head + 1) % len(l.queue)
	l.count--
	return q
}

func (l *Listener) runPackets() {
	var clocks [SlotCount]timeline
	var output rtp.Packet
	for {
		l.mu.Lock()
		for l.count == 0 && l.view.Load() != nil {
			l.pending.Wait()
		}
		if l.count == 0 {
			l.mu.Unlock()
			return
		}
		q := l.popLocked()
		l.mu.Unlock()

		slot, b := q.slot, q.buffer
		i := slot.index
		if view := l.view.Load(); view != nil && view[i] == slot && time.Since(b.at) < packetTTL &&
			slot.source.stream.Load() == b.stream && slot.source.permits(l.self) {
			clock := &clocks[i]
			if clock.rewrite(slot, b, &output) {
				l.write(i, &output, clock.sequence, clock.timestamp)
				output = rtp.Packet{}
			}
		}
		b.release()
	}
}

// Выходные часы живут столько же, сколько слот. Слабая ссылка не удерживает
// уже снятую публикацию, если на этот слот больше не поступит RTP.
type timeline struct {
	slot                                  weak.Pointer[assignment]
	stream, inputSequence, inputTimestamp uint64
	sequence, timestamp                   uint64
	duration                              uint32
	last                                  time.Time
}

func (t *timeline) rewrite(slot *assignment, b *packetBuffer, out *rtp.Packet) bool {
	switching := t.slot.Value() != slot || t.stream != b.stream
	if !t.last.IsZero() {
		if b.at.Before(t.last) {
			return false
		}
		if switching {
			t.sequence++
			gap := b.at.Sub(t.last)
			samples := uint64(gap/time.Second)*48000 + uint64(gap%time.Second)*48000/uint64(time.Second)
			t.timestamp += max(uint64(t.duration), samples)
		} else {
			if b.sequence <= t.inputSequence || b.timestamp <= t.inputTimestamp {
				return false
			}
			t.sequence += b.sequence - t.inputSequence
			t.timestamp += b.timestamp - t.inputTimestamp
		}
	}
	if switching {
		t.slot = weak.Make(slot)
		t.stream = b.stream
	}
	t.inputSequence, t.inputTimestamp = b.sequence, b.timestamp
	t.duration, t.last = b.duration, b.at
	*out = rtp.Packet{
		Header: rtp.Header{
			Version: 2, PayloadType: b.payloadType, Marker: switching || b.marker,
			SequenceNumber: uint16(t.sequence), Timestamp: uint32(t.timestamp),
		},
		Payload: b.payload,
	}
	return true
}
