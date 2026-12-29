// Пакет audio выбирает и доставляет голоса каждому слушателю без зависимости от RTC.
package audio

import (
	"sync"
	"time"

	"github.com/pion/rtp"
)

const (
	SlotCount     = 5
	routeInterval = 20 * time.Millisecond
	onsetDelay    = 120 * time.Millisecond
)

// Комната публикует неизменяемые маршруты. Входящий RTP не берёт блокировку комнаты.
type Room struct {
	mu        sync.Mutex
	closed    bool
	done      chan struct{}
	sources   map[string]*Source
	listeners map[*Listener]struct{}
	top       [SlotCount + 1]candidate
}

type candidate struct {
	source          *Source
	score, priority int
}

type routeList []*assignment

// NewRoom запускает один цикл выбора спикеров на всю комнату.
func NewRoom() *Room {
	r := newRoom()
	go r.run()
	return r
}

func newRoom() *Room {
	return &Room{
		done: make(chan struct{}), sources: make(map[string]*Source), listeners: make(map[*Listener]struct{}),
	}
}

func (r *Room) run() {
	ticker := time.NewTicker(routeInterval)
	defer ticker.Stop()

	for {
		select {
		case <-r.done:
			return
		case <-ticker.C:
			r.update()
		}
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

	// Сначала прекращаем маршрутизацию, затем освобождаем очереди слушателей.
	for _, s := range r.sources {
		s.closeLocked()
	}
	for l := range r.listeners {
		l.closeLocked()
	}

	clear(r.sources)
	clear(r.listeners)
	clear(r.top[:])
}

// write и sendMap могут работать параллельно. Пакет действителен только до возврата
// из write. Закрытие не ждёт уже начатых вызовов.
func (r *Room) AddListener(self string, write func(int, *rtp.Packet, uint64, uint64), sendMap func([SlotCount]string)) *Listener {
	l := &Listener{room: r, self: self, write: write, sendMap: sendMap, maps: make(chan struct{}, 1)}
	l.view.Store(&listenerView{})
	l.pending.L = &l.mu

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		l.closeLocked()
		return l
	}
	r.listeners[l] = struct{}{}
	l.assignLocked()

	// Медиа и карта слотов не должны блокировать друг друга.
	if write != nil {
		go l.runPackets()
	}
	if sendMap != nil {
		go l.runMaps()
	}
	return l
}

// AddSource регистрирует актуальную публикацию микрофона пользователя.
// При повторной публикации прежний Source больше не участвует в выборе.
func (r *Room) AddSource(user string, allowed func(self string) bool) *Source {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := &Source{room: r, user: user, allowed: allowed}
	if r.closed || user == "" {
		s.closeLocked()
		return s
	}

	previous := r.sources[user]
	r.sources[user] = s
	if previous != nil {
		previous.closeLocked()
		r.rebuildLocked(time.Now())
	}
	return s
}

// PermissionsChanged пересчитывает назначения сразу, не ожидая тика.
func (r *Room) PermissionsChanged() {
	r.update()
}

func (r *Room) update() {
	r.mu.Lock()
	if !r.closed {
		r.rebuildLocked(time.Now())
	}
	r.mu.Unlock()
}

// rebuildLocked обновляет рейтинг, персональные слоты и обратные маршруты.
// Вызывается под Room.mu; RTP читает опубликованный снимок независимо.
func (r *Room) rebuildLocked(now time.Time) {
	r.rankLocked(now)

	changed := false
	for l := range r.listeners {
		if l.assignLocked() {
			changed = true
		}
	}

	if changed {
		r.routesLocked()
	}
}

func (c candidate) ahead(other candidate) bool {
	if other.source == nil {
		return true
	}
	if c.score != other.score {
		return c.score > other.score
	}
	if c.priority != other.priority {
		return c.priority > other.priority
	}
	return c.source.user < other.source.user
}

// rankLocked поддерживает отсортированный Top-6 без сортировки всех источников.
// При равной громкости сохраняется приоритет предыдущего рейтинга.
func (r *Room) rankLocked(now time.Time) {
	clear(r.top[:])
	for _, s := range r.sources {
		s.mu.Lock()
		v := s.voice
		s.mu.Unlock()

		priority := s.priority
		s.priority = 0
		// Отсчёт, пришедший во время пересчёта, уже актуален, даже если он новее now.
		if v.lastVoice.IsZero() || now.Sub(v.lastVoice) >= speechHold {
			continue
		}
		if v.onset.After(s.waitSince) {
			// Пауза могла закончиться до первого тика после истечения speechHold.
			priority, s.waitSince = 0, v.onset
		}

		// Плавный вход нового спикера снижает частоту переключений.
		c := candidate{source: s, score: int(v.score + 0.5), priority: priority}
		if priority == 0 {
			// Штраф убывает только с приходом речи, не от ожидания одного пакета.
			const penalty = 6
			wait := min(max(v.lastVoice.Sub(s.waitSince), 0), onsetDelay)
			c.score -= penalty - int(wait/(onsetDelay/penalty))
		} else {
			s.waitSince = now
			if v.lastPacket.After(now) {
				s.waitSince = v.lastPacket
			}
		}

		// Вставляем кандидата только в ограниченный массив лидеров.
		for i, old := range r.top[:] {
			if c.ahead(old) {
				copy(r.top[i+1:], r.top[i:])
				r.top[i] = c
				break
			}
		}
	}

	// Приоритет сохраняется до следующего пересчёта рейтинга.
	for i, c := range r.top[:] {
		if c.source == nil {
			break
		}
		c.source.priority = len(r.top) - i
	}
}

// Шестой заменяет самого слушателя или недоступного автора. Оставшиеся
// в пятёрке сохраняют свои слоты независимо от порядка в рейтинге.
func (l *Listener) assignLocked() bool {
	var selected [SlotCount]*Source
	n := 0
	for _, c := range l.room.top[:] {
		if c.source == nil || n == SlotCount {
			break
		}
		if c.source.permits(l.self) {
			selected[n] = c.source
			n++
		}
	}

	// Сначала переносим неизменившиеся назначения в те же позиции.
	old := l.view.Load()
	var next listenerView
	for i, slot := range old {
		if slot == nil {
			continue
		}
		for j, source := range selected[:n] {
			if slot.source == source {
				next[i], selected[j] = slot, nil
				break
			}
		}
	}

	// Новые авторы занимают освободившиеся слоты.
	i := 0
	for _, source := range selected[:n] {
		if source != nil {
			for next[i] != nil {
				i++
			}
			next[i] = &assignment{source: source, listener: l, index: i, enabled: l.enabled[i]}
		}
	}

	if *old == next {
		return false
	}

	// Публикуем новый снимок целиком. Старые assignment остаются неизменными.
	view := next
	l.view.Store(&view)
	l.signalMapLocked()
	return true
}

// routesLocked инвертирует карту «слушатель → слоты» в «источник → получатели».
// Каждый Source использует свой атомарно опубликованный список на пути RTP.
func (r *Room) routesLocked() {
	routes := make(map[*Source]routeList, len(r.top))
	for l := range r.listeners {
		if l.write == nil {
			continue
		}
		for _, slot := range l.view.Load() {
			if slot != nil && slot.enabled {
				routes[slot.source] = append(routes[slot.source], slot)
			}
		}
	}

	// Публикуем готовые списки и убираем маршруты для невыбранных источников.
	for _, s := range r.sources {
		if entries := routes[s]; len(entries) != 0 {
			active := entries
			s.routes.Store(&active)
		} else if s.routes.Load() != nil {
			s.routes.Store(nil)
		}
	}
}
