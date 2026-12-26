// Package audio implements the native Top-5 policy without depending on rtc.
package audio

import (
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/rtp"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	routeInterval = 20 * time.Millisecond
	mapInterval   = 2 * time.Second
	packetTTL     = 100 * time.Millisecond
	packetQueue   = 32
)

// Room owns the selector and immutable source-to-output routing snapshots.
// Neither its mutex nor a recipient callback is on the incoming RTP path.
// The two callbacks of a listener may run concurrently. Packets passed to write
// are borrowed until write returns; a callback must copy anything it retains.
// Close invalidates pending work without waiting for an already running callback.
type Room struct {
	mu         sync.Mutex
	closed     bool
	nextID     uint64
	sources    map[*Source]struct{}
	listeners  map[*Listener]struct{}
	selector   selector
	current    map[string]sourceChoice
	next       map[string]sourceChoice
	candidates []candidate
	ranked     []string
	done       chan struct{}
	wake       chan struct{}
}

type sourceChoice struct {
	source *Source
	voice  voice
}

type sourceRoutes struct{ entries []route }
type route struct {
	listener   *Listener
	index      int
	generation uint64
}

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

type listenerView struct {
	users       [slotCount]string
	sources     [slotCount]*Source
	generations [slotCount]uint64
	enabled     [slotCount]bool
	expires     time.Time
	active      bool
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
	issued    time.Time // room.mu
	expires   time.Time // room.mu
	granted   bool      // room.mu; also remembers an expired grant's watermark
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

type packetBuffer struct {
	refs   atomic.Int32
	packet rtp.Packet
	data   []byte
}

var packetBuffers = sync.Pool{New: func() any { return new(packetBuffer) }}
var queueDrops = promauto.NewCounter(prometheus.CounterOpts{
	Name: "livekit_audio_slot_queue_drops_total",
	Help: "RTP packets rejected by full personal audio queues.",
})

func (b *packetBuffer) release() {
	if b.refs.Add(-1) == 0 {
		b.packet = rtp.Packet{}
		packetBuffers.Put(b)
	}
}

func NewRoom() *Room {
	r := &Room{
		sources: make(map[*Source]struct{}), listeners: make(map[*Listener]struct{}),
		current: make(map[string]sourceChoice), next: make(map[string]sourceChoice),
		done: make(chan struct{}), wake: make(chan struct{}, 1),
	}
	go r.run()
	return r
}

func (r *Room) run() {
	ticker := time.NewTicker(routeInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.done:
			return
		case <-ticker.C:
		case <-r.wake:
		}
		r.mu.Lock()
		if !r.closed {
			r.rebuildLocked(time.Now())
		}
		r.mu.Unlock()
	}
}

func (r *Room) wakeUp() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (r *Room) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	r.closed = true
	close(r.done)
	for s := range r.sources {
		s.closed.Store(true)
		s.epoch.Add(1)
		s.routes.Store(nil)
	}
	for l := range r.listeners {
		l.closeLocked()
	}
	clear(r.sources)
	clear(r.listeners)
	clear(r.current)
	clear(r.next)
}

func (r *Room) AddListener(self string, write func(int, *rtp.Packet), sendMap func([slotCount]string)) *Listener {
	l := &Listener{
		room: r, self: self, write: write, sendMap: sendMap,
		queue: make(chan queuedPacket, packetQueue), maps: make(chan struct{}, 1), done: make(chan struct{}), idle: make(chan struct{}, 1),
	}
	l.view.Store(&listenerView{})
	r.mu.Lock()
	if r.closed {
		l.closeLocked()
	} else {
		r.listeners[l] = struct{}{}
	}
	r.mu.Unlock()
	go l.runPackets()
	go l.runMaps()
	return l
}

func (r *Room) AddSource(user string, local bool, allowed func(self string) bool) *Source {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextID++
	s := &Source{room: r, user: user, key: strconv.FormatUint(r.nextID, 10), id: r.nextID, local: local, allowed: allowed}
	if r.closed || user == "" {
		s.closed.Store(true)
		return s
	}
	for old := range r.sources {
		if old.user == user && old.local == local {
			old.closed.Store(true)
			old.epoch.Add(1)
			old.routes.Store(nil)
			delete(r.sources, old)
		}
	}
	r.sources[s] = struct{}{}
	r.rebuildLocked(time.Now())
	return s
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
func (s *Source) Push(packet *rtp.Packet, levelID uint8, reported float32) {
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
	s.levels.push(s.user, packet, levelID, reported, now)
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

// PermissionsChanged re-evaluates the complete ranking, not just its first six:
// publisher-specific restrictions can require an arbitrarily deep reserve.
func (r *Room) PermissionsChanged() {
	r.mu.Lock()
	if !r.closed {
		r.rebuildLocked(time.Now())
	}
	r.mu.Unlock()
}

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

// Grant accepts a live, at-most-15-second UTC-independent instant interval.
// An exact retransmission is idempotent. Conflicting or older grants cannot
// shorten or extend the latest grant, including after that grant expires.
func (l *Listener) Grant(issued, expires time.Time) bool {
	now := time.Now()
	if issued.IsZero() || issued.After(now) || !expires.After(now) || !expires.After(issued) || expires.Sub(issued) > 15*time.Second {
		return false
	}
	r := l.room
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || l.closed.Load() {
		return false
	}
	if l.granted {
		if issued.Equal(l.issued) {
			return expires.Equal(l.expires)
		}
		if issued.Before(l.issued) || expires.Before(l.expires) {
			return false
		}
	}
	// Never let an expired grant's queued audio become live after renewal.
	if l.granted && !l.expires.After(now) {
		old := *l.view.Load()
		for i := range old.generations {
			old.generations[i]++
		}
		l.view.Store(&old)
	}
	l.granted, l.issued, l.expires = true, issued, expires
	r.rebuildLocked(now)
	l.signalMap()
	return true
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

func (r *Room) rebuildLocked(now time.Time) {
	clear(r.next)
	for source := range r.sources {
		if source.closed.Load() || source.muted.Load() {
			continue
		}
		old, exists := r.next[source.user]
		if exists && (old.source.local && !source.local || old.source.local == source.local && old.source.id > source.id) {
			continue
		}
		source.mu.Lock()
		var v voice
		if level := source.levels.voices[source.user]; level != nil {
			v = *level
		}
		source.mu.Unlock()
		// Ingress does not take the room lock. A packet arriving during this
		// snapshot must not look like a future voice and lose its slot for a tick.
		if v.lastVoice.After(now) {
			now = v.lastVoice
		}
		r.next[source.user] = sourceChoice{source: source, voice: v}
	}
	for user := range r.selector.voices {
		if _, exists := r.next[user]; !exists {
			r.selector.remove(user)
		}
	}
	if r.selector.voices == nil {
		r.selector.voices = make(map[string]*voice)
	}
	for user, choice := range r.next {
		if choice.voice.lastVoice.IsZero() || now.Sub(choice.voice.lastVoice) >= speechHold {
			r.selector.remove(user)
			continue
		}
		v := r.selector.voices[user]
		previous := r.current[user]
		if v == nil {
			v = new(voice)
			r.selector.voices[user] = v
		}
		priority, wait := v.priority, v.waitSince
		*v = choice.voice
		if previous.source == choice.source && previous.voice.waitSince.Equal(choice.voice.waitSince) {
			v.priority, v.waitSince = priority, wait
		}
	}
	r.current, r.next = r.next, r.current
	r.rankLocked(now)
	changed := false
	for l := range r.listeners {
		old := l.view.Load()
		next := *old
		next.active = l.granted && l.expires.After(now)
		next.expires, next.enabled = l.expires, l.enabled
		var users []string
		if next.active {
			var selected [slotCount]string
			n := 0
			for _, user := range r.ranked {
				source := r.current[user].source
				if source != nil && source.permits(l.self) {
					selected[n] = user
					n++
					if n == slotCount {
						break
					}
				}
			}
			users = selected[:n]
		}
		assigned := layout(next.users)
		assigned.assign(users, l.self)
		next.users = [slotCount]string(assigned)
		for i, user := range next.users {
			var source *Source
			if user != "" {
				source = r.current[user].source
			}
			next.sources[i] = source
			if source != old.sources[i] || next.active != old.active || next.enabled[i] != old.enabled[i] {
				next.generations[i]++
			}
		}
		if next != *old {
			updated := new(listenerView)
			*updated = next
			l.view.Store(updated)
			changed = true
			if next.users != old.users || next.active != old.active {
				l.signalMap()
			}
		}
	}
	if changed {
		r.routesLocked()
	}
}

func (r *Room) rankLocked(now time.Time) {
	// Snapshot the shared comparison before top updates incumbent state, then
	// retain the unbounded tail for publisher-specific permission exclusions.
	r.candidates = r.candidates[:0]
	for user, v := range r.selector.voices {
		if age := now.Sub(v.lastVoice); age < 0 || age >= speechHold {
			continue
		}
		r.candidates = append(r.candidates, v.candidate(user))
	}
	slices.SortFunc(r.candidates, func(a, b candidate) int {
		if a.ahead(b) {
			return -1
		}
		if b.ahead(a) {
			return 1
		}
		return 0
	})
	r.ranked = append(r.ranked[:0], r.selector.top(now)...)
	for _, c := range r.candidates[len(r.ranked):] {
		r.ranked = append(r.ranked, c.user)
	}
}

func (r *Room) routesLocked() {
	routes := make(map[*Source][]route)
	for l := range r.listeners {
		view := l.view.Load()
		if !view.active || l.closed.Load() {
			continue
		}
		for i, source := range view.sources {
			if source != nil && view.enabled[i] && l.write != nil {
				routes[source] = append(routes[source], route{listener: l, index: i, generation: view.generations[i]})
			}
		}
	}
	for source := range r.sources {
		if entries := routes[source]; len(entries) != 0 {
			source.routes.Store(&sourceRoutes{entries: entries})
		} else {
			source.routes.Store(nil)
		}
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
	if l.closed.Load() || !view.active || !view.expires.After(now) || now.Sub(q.at) >= packetTTL ||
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
	sent := false
	for {
		periodic := false
		select {
		case <-l.done:
			return
		case <-l.maps:
		case <-ticker.C:
			periodic = true
		}
		view := l.view.Load()
		if l.closed.Load() || l.sendMap == nil {
			continue
		}
		live := view.active && view.expires.After(time.Now())
		if !live && (!sent || periodic) {
			continue
		}
		users := view.users
		if !live {
			users = [slotCount]string{}
			sent = false
		} else {
			sent = true
			for i, source := range view.sources {
				if source != nil && !source.permits(l.self) {
					users[i] = ""
					l.room.wakeUp()
				}
			}
		}
		l.sendMap(users)
	}
}
