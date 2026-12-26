package main

import (
	"fmt"
	"math"
	"time"

	"github.com/pion/webrtc/v4"
)

// Fixed 100 us bins up to 2 s keep memory bounded even at 150 listeners.
// Overflow is counted and max remains exact; a saturated percentile is emitted
// as >=2000 ms instead of claiming precision outside the histogram range.
const histogramBins = 20001
const histogramStep = 100 * time.Microsecond

type histogram struct {
	bins                     [histogramBins]uint64
	count, overflow, above40 uint64
	max, sumAbove40          time.Duration
}

func (h *histogram) add(d time.Duration) {
	if d < 0 {
		d = 0
	}
	bin := int(d / histogramStep)
	if bin >= histogramBins {
		bin = histogramBins - 1
		h.overflow++
	}
	h.bins[bin]++
	h.count++
	if d > h.max {
		h.max = d
	}
	if d > 40*time.Millisecond {
		h.above40++
		h.sumAbove40 += d
	}
}
func (h *histogram) merge(other *histogram) {
	for i, n := range other.bins {
		h.bins[i] += n
	}
	h.count += other.count
	h.overflow += other.overflow
	h.above40 += other.above40
	h.sumAbove40 += other.sumAbove40
	if other.max > h.max {
		h.max = other.max
	}
}
func (h *histogram) percentile(q float64) any {
	if h.count == 0 {
		return nil
	}
	target := uint64(math.Ceil(float64(h.count) * q))
	var sum uint64
	for i, n := range h.bins {
		sum += n
		if sum >= target {
			if i == histogramBins-1 {
				return ">=2000"
			}
			return float64(time.Duration(i+1)*histogramStep) / float64(time.Millisecond)
		}
	}
	return nil
}
func (h *histogram) report() map[string]any {
	return map[string]any{"samples": h.count, "p95_ms": h.percentile(.95), "p99_ms": h.percentile(.99), "p99_9_ms": h.percentile(.999), "max_ms": float64(h.max) / float64(time.Millisecond), "overflow_2s": h.overflow, "gt40_packets": h.above40, "gt40_total_ms": float64(h.sumAbove40) / float64(time.Millisecond)}
}

type statistics struct {
	Packets, Maps, MapChanges, MapMismatches, Stale        uint64
	Gaps40, GapTime, GapExcess, SequenceMissing, Reordered uint64
	Onsets, OnsetMissing                                   uint64
	Slots                                                  [5]uint64
	sources                                                []uint64
	sendLatency, scheduledLatency                          histogram
}

func newStatistics(n int) *statistics { return &statistics{sources: make([]uint64, n)} }
func (s *statistics) reset() {
	sources := s.sources
	clear(sources)
	*s = statistics{sources: sources}
}
func (s *statistics) merge(other *statistics) {
	s.Packets += other.Packets
	s.Maps += other.Maps
	s.MapChanges += other.MapChanges
	s.MapMismatches += other.MapMismatches
	s.Stale += other.Stale
	s.Gaps40 += other.Gaps40
	s.GapTime += other.GapTime
	s.GapExcess += other.GapExcess
	s.SequenceMissing += other.SequenceMissing
	s.Reordered += other.Reordered
	s.Onsets += other.Onsets
	s.OnsetMissing += other.OnsetMissing
	for i, n := range other.Slots {
		s.Slots[i] += n
	}
	for i, n := range other.sources {
		s.sources[i] += n
	}
	s.sendLatency.merge(&other.sendLatency)
	s.scheduledLatency.merge(&other.scheduledLatency)
}
func (s *statistics) report(listeners int, seconds float64) map[string]any {
	return map[string]any{
		"listeners": listeners, "rx_packets": s.Packets, "rx_per_listener_second": float64(s.Packets) / float64(listeners) / seconds,
		"maps": s.Maps, "map_changes": s.MapChanges, "map_changes_per_listener_second": float64(s.MapChanges) / float64(listeners) / seconds,
		"map_packet_races": s.MapMismatches, "stale_packets": s.Stale, "slot_packets": s.Slots,
		"gaps_gt40": s.Gaps40, "gaps_gt40_total_ms": float64(s.GapTime) / float64(time.Millisecond), "gaps_gt40_excess_ms": float64(s.GapExcess) / float64(time.Millisecond),
		"same_source_sequence_missing": s.SequenceMissing, "reordered_packets": s.Reordered,
		"onsets_observed": s.Onsets, "onset_initial_packets_missing": s.OnsetMissing,
		"send_to_read": s.sendLatency.report(), "scheduled_to_read": s.scheduledLatency.report(),
	}
}

func (c *client) readTrack(track *webrtc.TrackRemote, slot int, owner, name string) {
	for {
		packet, _, err := track.ReadRTP()
		if err != nil {
			return
		} // Bridge unpublish and shutdown intentionally end readers.
		at := time.Now()
		// LiveKit flushes its original downtracks with Opus silence on close.
		if len(packet.Payload) == 0 || len(packet.Payload) >= 3 && string(packet.Payload[:3]) == "\xf8\xff\xfe" {
			continue
		}
		mark, err := c.p.parsePayload(packet.Payload)
		if err != nil {
			c.p.fail(fmt.Errorf("%s received %s/%s: %w", c.identity, owner, name, err))
			return
		}
		if c.recorder {
			if c.originalSource(owner, name) != mark.source {
				c.p.fail(fmt.Errorf("recorder original %s/%s carried source %s (reflection or cross-routing)", owner, name, userID(mark.source)))
				return
			}
		} else if c.index == mark.source {
			c.p.fail(fmt.Errorf("actual self audio delivered to %s on slot %d", c.identity, slot))
			return
		}
		if mark.sent > at.UnixNano()+int64(time.Millisecond) {
			c.p.fail(fmt.Errorf("packet clock is in the future"))
			return
		}
		c.mu.Lock()
		duplicate, stale := c.seen[mark.source].accept(mark.sequence)
		if duplicate {
			c.mu.Unlock()
			c.p.fail(fmt.Errorf("%s received duplicate source %s seq %d (loop/duplicate delivery)", c.identity, userID(mark.source), mark.sequence))
			return
		}
		s := c.stats
		if stale {
			s.Stale++
		}
		s.Packets++
		s.sources[mark.source]++
		c.totals[mark.source]++
		s.sendLatency.add(time.Duration(at.UnixNano() - mark.sent))
		s.scheduledLatency.add(time.Duration(at.UnixNano() - mark.scheduled))
		if !c.burstSeen[mark.source] || c.lastBurst[mark.source] != mark.burst {
			c.burstSeen[mark.source], c.lastBurst[mark.source] = true, mark.burst
			s.Onsets++
			s.OnsetMissing += uint64(mark.sequence - mark.burst)
		}
		persistentMismatch := false
		if !c.recorder {
			s.Slots[slot]++
			if c.mapSources[slot] != userID(mark.source) {
				s.MapMismatches++
				if c.mismatchAt[slot].IsZero() || c.mismatchSource[slot] != mark.source {
					c.mismatchAt[slot], c.mismatchSource[slot] = at, mark.source
				}
				persistentMismatch = at.Sub(c.mismatchAt[slot]) > 250*time.Millisecond
			} else {
				c.mismatchAt[slot] = time.Time{}
			}
			last := c.last[slot]
			if last.valid && last.source == mark.source {
				gap := at.Sub(last.at)
				if gap > 40*time.Millisecond {
					s.Gaps40++
					s.GapTime += uint64(gap)
					s.GapExcess += uint64(gap - 40*time.Millisecond)
				}
				d := int32(mark.sequence - last.seq)
				if d > 1 {
					s.SequenceMissing += uint64(d - 1)
				} else if d < 0 {
					s.Reordered++
				}
			}
			c.last[slot] = lastPacket{source: mark.source, seq: mark.sequence, at: at, valid: true}
		}
		c.mu.Unlock()
		if persistentMismatch {
			c.p.fail(fmt.Errorf("%s slot %d actual source disagrees with audio.slots for >250ms", c.identity, slot))
			return
		}
	}
}

func (p *probe) resetStats() {
	for _, c := range append(p.clients[:len(p.clients):len(p.clients)], p.recorder) {
		if c == nil {
			continue
		}
		c.mu.Lock()
		c.stats.reset()
		c.last = [5]lastPacket{}
		c.mu.Unlock()
	}
}
func (p *probe) window(label string, d time.Duration, active int) error {
	p.resetStats()
	return p.measure(label, d, active)
}
func (p *probe) measure(label string, d time.Duration, active int) error {
	before, err := p.media.call("stats")
	if err != nil {
		return err
	}
	p.emit(map[string]any{"kind": "begin", "window": label, "media_pid": p.media.cmd.Process.Pid})
	start := time.Now()
	sent, skipped := p.sent.Load(), p.generatorSkipped.Load()
	if err := p.pause(d); err != nil {
		return err
	}
	seconds := time.Since(start).Seconds()
	after, err := p.media.call("stats")
	if err != nil {
		return err
	}
	p.emit(map[string]any{"kind": "end", "window": label, "bridge_alloc_bytes": after.Allocated - before.Allocated})
	all, origin, edge := newStatistics(p.o.n), newStatistics(p.o.n), newStatistics(p.o.n)
	minRate, maxRate := math.Inf(1), float64(0)
	var badSlots []string
	for _, c := range p.clients {
		c.mu.Lock()
		all.merge(c.stats)
		if c.index%2 == 0 {
			origin.merge(c.stats)
		} else {
			edge.merge(c.stats)
		}
		rate := float64(c.stats.Packets) / seconds
		minRate = math.Min(minRate, rate)
		maxRate = math.Max(maxRate, rate)
		for i, n := range c.stats.Slots {
			if n == 0 {
				badSlots = append(badSlots, fmt.Sprintf("%s/slot:%d", c.identity, i))
			}
		}
		c.mu.Unlock()
	}
	p.recorder.mu.Lock()
	recorder := p.recorder.stats.report(1, seconds)
	originalCounts := make(map[string]uint64, active)
	for i, n := range p.recorder.stats.sources {
		if i < active {
			originalCounts[userID(i)] = n
		}
	}
	recorder["original_packets"] = originalCounts
	p.recorder.mu.Unlock()
	p.emit(map[string]any{"kind": "window", "window": label, "mode": "native", "seconds": seconds, "active_sources": active, "sent_packets": p.sent.Load() - sent, "generator_skipped_ticks": p.generatorSkipped.Load() - skipped, "all": all.report(p.o.n, seconds), "origin": origin.report(p.o.n/2, seconds), "edge": edge.report(p.o.n/2, seconds), "recorder": recorder, "min_listener_rx_second": minRate, "max_listener_rx_second": maxRate, "empty_receiving_slots": badSlots, "onset_note": "first observed source sequence minus talkspurt start; includes selector/subscription delay, not UDP loss", "gap_note": "ReadRTP interarrival >40ms within the same slot/source; map races <=250ms allowed"})
	if len(badSlots) > 0 {
		return fmt.Errorf("%s has empty receiving slots: %v", label, badSlots)
	}
	return nil
}

func (p *probe) sixReady() bool {
	for _, c := range p.clients {
		c.mu.Lock()
		ready := true
		for i, seen := range c.slotsSeen {
			if !seen || c.mapSources[i] == "" {
				ready = false
			}
		}
		if c.index < 6 {
			for source := range 6 {
				if source != c.index && c.stats.sources[source] == 0 {
					ready = false
				}
			}
		}
		c.mu.Unlock()
		if !ready {
			return false
		}
	}
	totals := p.recorder.sourceTotals()
	for i := range 6 {
		if totals[i] == 0 {
			return false
		}
	}
	return true
}
func (p *probe) allOriginals() bool {
	for _, n := range p.recorder.sourceTotals() {
		if n == 0 {
			return false
		}
	}
	return true
}
func (p *probe) checkSix() error {
	for _, c := range p.clients {
		c.mu.Lock()
		distinct := 0
		for source, n := range c.stats.sources {
			if n == 0 {
				continue
			}
			if source >= 6 || source == c.index {
				c.mu.Unlock()
				return fmt.Errorf("six-speaker wrong actual source %s -> %s", userID(source), c.identity)
			}
			distinct++
		}
		c.mu.Unlock()
		// A non-publishing listener can hear all six across successive maps,
		// never six at once. Each of the six speakers must hear the other five.
		if distinct < 5 || c.index < 6 && distinct != 5 {
			return fmt.Errorf("%s heard %d sources, want five including the reserve when self is selected", c.identity, distinct)
		}
	}
	p.emit(map[string]any{"kind": "check", "check": "six-speaker actual reserve", "ok": true})
	return nil
}
func (p *probe) checkFull() error {
	for _, c := range p.clients {
		c.mu.Lock()
		// Unlike the six-speaker case, a larger ranking may legitimately
		// select only authors from one node.
		for i, seen := range c.slotsSeen {
			if !seen || c.stats.Slots[i] == 0 {
				c.mu.Unlock()
				return fmt.Errorf("%s missing actual audio on slot:%d", c.identity, i)
			}
		}
		c.mu.Unlock()
	}
	p.recorder.mu.Lock()
	defer p.recorder.mu.Unlock()
	for source, n := range p.recorder.stats.sources {
		if n == 0 {
			return fmt.Errorf("Origin recorder missing actual original %s", userID(source))
		}
	}
	return nil
}
