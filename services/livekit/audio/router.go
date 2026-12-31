// Package audio implements the native Top-5 policy without depending on rtc.
package audio

import (
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/pion/rtp"
)

const routeInterval = 20 * time.Millisecond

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

type route struct {
	listener   *Listener
	index      int
	generation uint64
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
		r.rebuildLocked(time.Now())
		l.signalMap()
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

// PermissionsChanged re-evaluates the complete ranking, not just its first six:
// publisher-specific restrictions can require an arbitrarily deep reserve.
func (r *Room) PermissionsChanged() {
	r.mu.Lock()
	if !r.closed {
		r.rebuildLocked(time.Now())
	}
	r.mu.Unlock()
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
		next.enabled = l.enabled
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
		assigned := layout(next.users)
		assigned.assign(selected[:n], l.self)
		next.users = [slotCount]string(assigned)
		for i, user := range next.users {
			var source *Source
			if user != "" {
				source = r.current[user].source
			}
			next.sources[i] = source
			if source != old.sources[i] || next.enabled[i] != old.enabled[i] {
				next.generations[i]++
			}
		}
		if next != *old {
			updated := new(listenerView)
			*updated = next
			l.view.Store(updated)
			changed = true
			if next.users != old.users {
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
		if l.closed.Load() {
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
