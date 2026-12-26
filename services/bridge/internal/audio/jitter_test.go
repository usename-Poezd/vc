package audio

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/pion/rtp"
)

func TestSelectorFanoutStableUnderRTPJitter(t *testing.T) {
	for _, n := range []int{96, 150} {
		for _, shuffled := range []bool{false, true} {
			t.Run(fmt.Sprintf("voices=%d/shuffled=%t", n, shuffled), func(t *testing.T) {
				runJitter(t, n, shuffled)
			})
		}
	}
}

func runJitter(t *testing.T, n int, shuffled bool) {
	type participant struct {
		user    string
		packet  *rtp.Packet
		pending int
		out     output
		mapped  layout
		rx      int
	}
	var sel selector
	fan := newFanout()
	people := make([]participant, n)
	for i := range people {
		id, level := i, 12+(i*7)%21
		if shuffled {
			id, level = (i*37+17)%n, 8+(i*11)%23
		}
		p := &people[i]
		p.user = fmt.Sprintf("u%03d", id)
		p.packet = withLevel(t, byte(level), 1)
		p.packet.SSRC = uint32(i + 1)
		p.out.queue = make(chan delivery, 32)
		fan.listeners[p.user] = &p.out
	}

	// Warm up six voices, then all microphones. Measure 20 virtual seconds.
	const ticks = 1000
	var changes, total int
	for tick := -150; tick < ticks; tick++ {
		now := time.Unix(1_800_000_000, int64(tick)*int64(20*time.Millisecond))
		top := sel.top(now)
		fan.dispatch(top, "", nil, now)
		for i := range people {
			if tick < -100 && i > slotCount {
				continue
			}
			p := &people[i]
			p.pending++
			// Hold 3–5 packets per source, then release the whole burst in order.
			if tick >= -100 && (tick+100+i*7)%31 < 3+i%3 {
				continue
			}
			for ; p.pending > 0; p.pending-- {
				p.packet.SequenceNumber++
				p.packet.Timestamp += 960
				sel.push(p.user, p.packet, 1, 0, now)
				if slices.Contains(top, p.user) {
					pkt := acquirePacket()
					pkt.Packet = *p.packet
					fan.dispatch(nil, p.user, pkt, now)
					pkt.release()
				}
			}
		}
		for i := range people {
			p := &people[i]
			for len(p.out.queue) > 0 {
				d := <-p.out.queue
				if d.packet == nil {
					if tick >= 0 && p.mapped != d.slots {
						changes++
					}
					p.mapped = d.slots
					continue
				}
				author := people[d.packet.SSRC-1].user
				d.packet.release()
				if author == p.user || author != p.mapped[d.index] || d.slots != p.mapped {
					t.Fatalf("%s: RTP from %s in slot %d, map %v, delivery %v", p.user, author, d.index, p.mapped, d.slots)
				}
				if tick >= 0 {
					p.rx++
				}
			}
		}
	}
	for _, p := range people {
		total += p.rx
		// Up to five held frames per slot can straddle either window edge.
		if p.rx < slotCount*(ticks-5) || p.rx > slotCount*(ticks+5) {
			t.Errorf("%s: %d RTP deliveries in 20 s", p.user, p.rx)
		}
	}
	t.Logf("%d map changes, %.2f RTP deliveries/s per listener", changes, float64(total)/float64(n*20))
	if changes != 0 {
		t.Errorf("%d personal map changes at constant levels", changes)
	}
}
