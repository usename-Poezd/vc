package audio

import (
	"sync/atomic"
	"time"

	"github.com/pion/rtp"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	mapInterval = 2 * time.Second
	packetTTL   = 100 * time.Millisecond
	packetQueue = 32
)

type listenerView struct {
	users       [slotCount]string
	sources     [slotCount]*Source
	generations [slotCount]uint64
	enabled     [slotCount]bool
}

// Listener has independent bounded RTP and coalescing map queues, so a blocked
// data-channel callback cannot stop audio, or any other listener.
type Listener struct {
	room      *Room
	self      string
	write     func(int, *rtp.Packet)
	sendMap   func([slotCount]string)
	closed    atomic.Bool
	view      atomic.Pointer[listenerView]
	enabled   [slotCount]bool
	queue     chan queuedPacket
	maps      chan struct{}
	done      chan struct{}
	producers atomic.Int32
	dropped   atomic.Uint64
	idle      chan struct{}
	timelines [slotCount]timeline // RTP worker only
	output    rtp.Packet
}

type queuedPacket struct {
	buffer     *packetBuffer
	source     *Source
	epoch      uint64
	index      int
	generation uint64
	at         time.Time
}

var queueDrops = promauto.NewCounter(prometheus.CounterOpts{
	Name: "livekit_audio_slot_queue_drops_total",
	Help: "RTP packets rejected by full personal audio queues.",
})

func (l *Listener) Close() {
	r := l.room
	r.mu.Lock()
	if !l.closed.Load() {
		l.closeLocked()
		delete(r.listeners, l)
		if !r.closed {
			r.routesLocked()
		}
	}
	r.mu.Unlock()
}

func (l *Listener) closeLocked() {
	if l.closed.Swap(true) {
		return
	}
	l.view.Store(&listenerView{})
	close(l.done)
}

func (l *Listener) Refresh() {
	if !l.closed.Load() {
		l.signalMap()
	}
}

func (l *Listener) Enable(index int, enabled bool) {
	if index < 0 || index >= slotCount {
		return
	}
	r := l.room
	r.mu.Lock()
	if !r.closed && !l.closed.Load() && l.enabled[index] != enabled {
		l.enabled[index] = enabled
		r.rebuildLocked(time.Now())
	}
	r.mu.Unlock()
}

func (l *Listener) signalMap() {
	select {
	case l.maps <- struct{}{}:
	default:
	}
}

// Dropped reports RTP packets rejected because this listener's queue was full.
func (l *Listener) Dropped() uint64 { return l.dropped.Load() }

func (l *Listener) enqueue(q queuedPacket) bool {
	l.producers.Add(1)
	defer func() {
		if l.producers.Add(-1) == 0 && l.closed.Load() {
			select {
			case l.idle <- struct{}{}:
			default:
			}
		}
	}()
	if l.closed.Load() {
		return false
	}
	select {
	case l.queue <- q:
		return true
	default:
		l.dropped.Add(1)
		queueDrops.Inc()
		return false
	}
}

func (l *Listener) runPackets() {
	defer func() {
		// Once closed, new producers cannot enqueue. Producers already inside
		// enqueue must finish before the final drain, without blocking Close.
		for l.producers.Load() != 0 {
			<-l.idle
		}
		for {
			select {
			case q := <-l.queue:
				q.buffer.release()
			default:
				return
			}
		}
	}()
	for {
		select {
		case <-l.done:
			return
		case q := <-l.queue:
			l.deliver(q)
			q.buffer.release()
		}
	}
}

func (l *Listener) deliver(q queuedPacket) {
	now := time.Now()
	view := l.view.Load()
	if l.closed.Load() || now.Sub(q.at) >= packetTTL ||
		!view.enabled[q.index] || view.generations[q.index] != q.generation || view.sources[q.index] != q.source ||
		q.source.epoch.Load() != q.epoch {
		return
	}
	if !q.source.permits(l.self) {
		l.room.wakeUp()
		return
	}
	packet, ok := l.timelines[q.index].rewrite(q.source.key, &q.buffer.packet, q.at)
	if ok {
		l.output = packet
		l.write(q.index, &l.output)
		l.output = rtp.Packet{}
	}
}

func (l *Listener) runMaps() {
	ticker := time.NewTicker(mapInterval)
	defer ticker.Stop()
	for {
		select {
		case <-l.done:
			return
		case <-l.maps:
		case <-ticker.C:
		}
		view := l.view.Load()
		if l.closed.Load() || l.sendMap == nil {
			continue
		}
		users := view.users
		for i, source := range view.sources {
			if source != nil && !source.permits(l.self) {
				users[i] = ""
				l.room.wakeUp()
			}
		}
		l.sendMap(users)
	}
}
