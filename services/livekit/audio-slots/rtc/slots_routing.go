package rtc

import (
	"slices"
	"time"
)

type candidate struct {
	input           *input
	score, priority int
}

func (c candidate) ahead(other candidate) bool {
	if other.input == nil {
		return true
	}
	if c.score != other.score {
		return c.score > other.score
	}
	if c.priority != other.priority {
		return c.priority > other.priority
	}
	return c.input.author < other.input.author
}

// Цикл комнаты читает оценку речи под тем же мьютексом, что и AudioTap.
// Только цикл меняет priority и waitSince.
func (in *input) candidate(now time.Time) candidate {
	v := &in.voice
	v.mu.Lock()
	onset, lastVoice, lastPacket, score := v.onset, v.lastVoice, v.lastPacket, v.score
	v.mu.Unlock()

	priority := v.priority
	v.priority = 0
	if lastVoice.IsZero() || now.Sub(lastVoice) >= speechHold {
		return candidate{}
	}
	// Автор мог замолчать и снова заговорить между пересчётами.
	if onset.After(v.waitSince) {
		priority, v.waitSince = 0, onset
	}

	c := candidate{input: in, score: int(score + 0.5), priority: priority}
	if priority == 0 {
		// Штраф уменьшается только с приходом новых пакетов речи.
		const penalty = 6
		wait := min(max(lastVoice.Sub(v.waitSince), 0), onsetDelay)
		c.score -= penalty - int(wait/(onsetDelay/penalty))
	} else if lastPacket.After(now) {
		v.waitSince = lastPacket
	} else {
		v.waitSince = now
	}
	return c
}

func (r *room) rank(now time.Time) [slotCount + 1]candidate {
	var top [slotCount + 1]candidate
	for _, in := range r.inputs {
		c := in.candidate(now)
		if c.input == nil {
			continue
		}
		for i, old := range top[:] {
			if c.ahead(old) {
				copy(top[i+1:], top[i:])
				top[i] = c
				break
			}
		}
	}
	for i, c := range top[:] {
		if c.input == nil {
			break
		}
		c.input.voice.priority = len(top) - i
	}
	return top
}

func (r *room) rebuild(now time.Time) {
	top := r.rank(now)
	var next [slotCount + 1]*input
	next[slotCount] = top[slotCount].input
	// Сохраняем места тех, кто остался в пятёрке. Остальных ставим по рейтингу.
	primary := top[:slotCount]
	for j, c := range primary {
		if c.input == nil {
			break
		}
		if i := slices.Index(r.slots[:slotCount], c.input); i >= 0 {
			next[i], primary[j].input = c.input, nil
		}
	}
	i := 0
	for _, c := range primary {
		if c.input == nil {
			continue
		}
		for next[i] != nil {
			i++
		}
		next[i] = c.input
	}
	if r.slots == next {
		return
	}
	r.slots = next
	r.publishRouting()
	for p := range r.outputs {
		r.writeMap(p)
	}
}

func (r *room) source(i int, self string) *input {
	in := r.slots[i]
	if in != nil && in.author == self {
		return r.slots[slotCount]
	}
	return in
}

// После Store уже начатая рассылка может продолжать читать прежние срезы.
func (r *room) publishRouting() {
	next := make(map[*input][]*output, len(r.slots))
	for p, outs := range r.outputs {
		if !p.CanSubscribe() {
			continue
		}
		self := string(p.Identity())
		for i, out := range outs {
			if in := r.source(i, self); in != nil {
				next[in] = append(next[in], out)
			}
		}
	}
	r.routing.Store(&next)
}

func (r *room) subscriptionChanged(p *ParticipantImpl) {
	r.dispatch(func() {
		if _, ok := r.outputs[p]; ok {
			r.publishRouting()
			r.writeMap(p)
		}
	})
}
