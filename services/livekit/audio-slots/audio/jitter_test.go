package audio

import (
	"fmt"
	"testing"
	"time"

	"github.com/pion/rtp"
)

func TestSelectorLayoutsStableUnderRTPJitter(t *testing.T) {
	for _, n := range []int{96, 150} {
		for _, shuffled := range []bool{false, true} {
			t.Run(fmt.Sprintf("voices=%d/shuffled=%t", n, shuffled), func(t *testing.T) {
				withRoom(t, func(t *testing.T, r *Room) { runJitter(t, r, n, shuffled) })
			})
		}
	}
}

func runJitter(t *testing.T, r *Room, n int, shuffled bool) {
	type participant struct {
		source   *Source
		listener *Listener
		packet   *rtp.Packet
		pending  int
		mapped   [SlotCount]string
		clocks   [SlotCount]timeline
		rx       int
	}
	people := make([]participant, n)
	for i := range people {
		id, level := i, 12+(i*7)%21
		if shuffled {
			id, level = (i*37+17)%n, 8+(i*11)%23
		}
		p := &people[i]
		user := fmt.Sprintf("u%03d", id)
		p.source = r.AddSource(user, nil)
		p.listener = r.AddListener(user, nil, nil)
		p.packet = withLevel(t, byte(level), 1)
		p.packet.SSRC = uint32(i + 1)
	}

	// Сначала говорят шестеро, затем все. После прогрева измеряем 20 секунд.
	const ticks = 1000
	var changes, total int
	for tick := -150; tick < ticks; tick++ {
		time.Sleep(routeInterval)
		r.update()
		for i := range people {
			p := &people[i]
			var mapped [SlotCount]string
			for j, slot := range p.listener.view.Load() {
				if slot != nil {
					mapped[j] = slot.source.user
				}
			}
			if mapped != p.mapped && tick >= 0 {
				changes++
			}
			p.mapped = mapped
		}
		for i := range people {
			if tick < -100 && i > SlotCount {
				continue
			}
			p := &people[i]
			p.pending++
			// Задерживаем 3–5 пакетов и выпускаем их разом в исходном порядке.
			if tick >= -100 && (tick+100+i*7)%31 < 3+i%3 {
				continue
			}
			for ; p.pending > 0; p.pending-- {
				p.packet.SequenceNumber++
				p.packet.Timestamp += 960
				seq, stamp := uint64(p.packet.SequenceNumber), uint64(p.packet.Timestamp)
				p.source.Push(p.packet, 1, seq, stamp, 1)
				if p.source.priority == 0 {
					continue
				}
				b := packetBuffer{at: time.Now(), sequence: seq, timestamp: stamp, stream: 1, duration: 960, payload: p.packet.Payload}
				for j := range people {
					listener := &people[j]
					for k, slot := range listener.listener.view.Load() {
						if slot == nil || slot.source != p.source {
							continue
						}
						if p.source.user == listener.listener.self {
							t.Fatalf("%s received its own RTP in slot %d", p.source.user, k)
						}
						var out rtp.Packet
						if !listener.clocks[k].rewrite(slot, &b, &out) {
							t.Fatalf("%s: rejected ordered RTP from %s in slot %d", listener.listener.self, p.source.user, k)
						}
						if tick >= 0 {
							listener.rx++
						}
					}
				}
			}
		}
	}
	for i := range people {
		p := &people[i]
		total += p.rx
		// На каждой границе окна в слоте могут задержаться до пяти кадров.
		if p.rx < SlotCount*(ticks-5) || p.rx > SlotCount*(ticks+5) {
			t.Errorf("%s: %d RTP deliveries in 20 s", p.source.user, p.rx)
		}
	}
	t.Logf("%d map changes, %.2f RTP deliveries/s per listener", changes, float64(total)/float64(n*20))
	if changes != 0 {
		t.Errorf("%d personal map changes at constant levels", changes)
	}
}
