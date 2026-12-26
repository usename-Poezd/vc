package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os/exec"
	"time"

	"github.com/pion/rtp"
)

const markerSize = 40

var markerMagic = [4]byte{'T', '5', 'P', '1'}

// ffmpeg is only a startup fixture encoder. Every RTP payload remains a real,
// independently decodable 20 ms Opus packet. Markers use Opus padding, NOT RTP
// padding (SFUs may remove RTP padding); this leaves the encoded audio intact.
func makeFixtures(ctx context.Context, ffmpeg string, n int) ([][][]byte, error) {
	fixtures := make([][][]byte, n)
	for i := range n {
		// CELT VBR avoids the encoder's own code-3 CBR padding; the probe
		// supplies the only padding when it adds the per-packet marker.
		cmd := exec.CommandContext(ctx, ffmpeg, "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", fmt.Sprintf("sine=frequency=%d:sample_rate=48000", 180+13*i), "-t", "0.24", "-ac", "1", "-c:a", "libopus", "-b:a", "32k", "-vbr", "on", "-frame_duration", "20", "-application", "lowdelay", "-f", "opus", "pipe:1")
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		data, err := cmd.Output()
		if err != nil {
			return nil, fmt.Errorf("encode test tone %d (install ffmpeg with libopus): %w: %s", i, err, stderr.String())
		}
		packets, err := opusPackets(data)
		if err != nil {
			return nil, fmt.Errorf("test tone %d: %w", i, err)
		}
		// Skip the encoder's initial pre-roll and final trimmed frame. RTP has
		// no Ogg pre-skip; all retained frames carry a full 20 ms of tone.
		if len(packets) < 4 {
			return nil, fmt.Errorf("test tone %d has too few frames", i)
		}
		packets = packets[1 : len(packets)-1]
		for _, frame := range packets {
			if len(frame) < 4 || frame[0]&3 != 0 || opusSamples(frame[0]) != 960 {
				return nil, fmt.Errorf("test tone %d is not single-frame 20ms Opus", i)
			}
		}
		fixtures[i] = packets
	}
	return fixtures, nil
}

// Ogg lacing preserves individual packets even when a page contains many
// frames or a packet spans pages. Header/comment packets are not audio.
func opusPackets(data []byte) ([][]byte, error) {
	var packets [][]byte
	var partial []byte
	for len(data) > 0 {
		if len(data) < 27 || string(data[:4]) != "OggS" || data[4] != 0 {
			return nil, fmt.Errorf("invalid Ogg page")
		}
		n := int(data[26])
		if len(data) < 27+n {
			return nil, fmt.Errorf("short Ogg segment table")
		}
		lacing := data[27 : 27+n]
		body := data[27+n:]
		consumed := 0
		for _, size := range lacing {
			end := consumed + int(size)
			if end > len(body) {
				return nil, fmt.Errorf("short Ogg packet")
			}
			partial = append(partial, body[consumed:end]...)
			consumed = end
			if size < 255 {
				if !bytes.HasPrefix(partial, []byte("OpusHead")) && !bytes.HasPrefix(partial, []byte("OpusTags")) {
					packets = append(packets, partial)
				}
				partial = nil
			}
		}
		data = body[consumed:]
	}
	if len(partial) != 0 {
		return nil, fmt.Errorf("unfinished Ogg packet")
	}
	return packets, nil
}
func opusSamples(toc byte) int {
	config := toc >> 3
	if config < 12 {
		return [...]int{480, 960, 1920, 2880}[config&3]
	}
	if config < 16 {
		return 480 << uint(config&1)
	}
	return 120 << uint(config&3)
}

type packetMark struct {
	source          int
	sequence, burst uint32
	scheduled, sent int64
}

func (p *probe) payload(source int, seq, burst uint32, scheduled time.Time) []byte {
	frames := p.fixtures[source]
	frame := frames[int(seq)%len(frames)]
	payload := make([]byte, len(frame)+2+markerSize)
	payload[0], payload[1], payload[2] = frame[0]&0xfc|3, 0x41, markerSize // code 3, one CBR frame, Opus padding
	copy(payload[3:], frame[1:])
	mark := payload[len(payload)-markerSize:]
	copy(mark, markerMagic[:])
	binary.BigEndian.PutUint64(mark[4:12], p.nonce)
	binary.BigEndian.PutUint32(mark[12:16], uint32(source))
	binary.BigEndian.PutUint32(mark[16:20], seq)
	binary.BigEndian.PutUint32(mark[20:24], burst)
	binary.BigEndian.PutUint64(mark[24:32], uint64(scheduled.UnixNano()))
	return payload
}
func (p *probe) parsePayload(payload []byte) (packetMark, error) {
	var m packetMark
	if len(payload) < markerSize+4 || payload[0]&3 != 3 || payload[1] != 0x41 || payload[2] != markerSize {
		return m, fmt.Errorf("not a marked real Opus frame")
	}
	mark := payload[len(payload)-markerSize:]
	if !bytes.Equal(mark[:4], markerMagic[:]) || binary.BigEndian.Uint64(mark[4:12]) != p.nonce {
		return m, fmt.Errorf("foreign or damaged packet marker")
	}
	m.source = int(binary.BigEndian.Uint32(mark[12:16]))
	m.sequence = binary.BigEndian.Uint32(mark[16:20])
	m.burst = binary.BigEndian.Uint32(mark[20:24])
	m.scheduled = int64(binary.BigEndian.Uint64(mark[24:32]))
	m.sent = int64(binary.BigEndian.Uint64(mark[32:40]))
	if m.source < 0 || m.source >= len(p.fixtures) {
		return m, fmt.Errorf("invalid marked source %d", m.source)
	}
	frames := p.fixtures[m.source]
	frame := frames[int(m.sequence)%len(frames)]
	if payload[0]&0xfc != frame[0]&0xfc || !bytes.Equal(payload[3:len(payload)-markerSize], frame[1:]) {
		return m, fmt.Errorf("Opus audio bytes do not match marked source %d sequence %d", m.source, m.sequence)
	}
	if m.sent < m.scheduled || m.scheduled <= 0 {
		return m, fmt.Errorf("invalid packet clocks")
	}
	return m, nil
}

type pending struct {
	payload  []byte
	sequence uint32
}
type sourceSender struct {
	sequence, burst uint32
	active          bool
	queue           []pending
}

func (p *probe) send() {
	senders := make([]sourceSender, len(p.clients))
	for i := range senders {
		senders[i].queue = make([]pending, 0, 6)
	}
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	var tick uint64
	var previous time.Time
	for {
		select {
		case <-p.ctx.Done():
			return
		case scheduled := <-ticker.C:
			if !previous.IsZero() {
				if skipped := scheduled.Sub(previous)/(20*time.Millisecond) - 1; skipped > 0 {
					p.generatorSkipped.Add(uint64(skipped))
				}
			}
			previous = scheduled
			active, jitter := int(p.active.Load()), p.jitter.Load()
			for i, c := range p.clients {
				s := &senders[i]
				if i >= active {
					s.active = false
					s.queue = s.queue[:0]
					continue
				}
				if !s.active {
					s.active = true
					s.burst = s.sequence
				}
				s.queue = append(s.queue, pending{p.payload(i, s.sequence, s.burst, scheduled), s.sequence})
				s.sequence++
				if jitter && (tick+uint64(7*i))%31 < uint64(3+i%3) {
					continue
				}
				for _, queued := range s.queue {
					binary.BigEndian.PutUint64(queued.payload[len(queued.payload)-8:], uint64(time.Now().UnixNano()))
					packet := rtp.Packet{Header: rtp.Header{Version: 2, PayloadType: 111, SequenceNumber: uint16(queued.sequence), Timestamp: queued.sequence * 960, SSRC: uint32(i + 1001)}, Payload: queued.payload}
					if id := c.track.levelID.Load(); id != 0 {
						if err := packet.SetExtension(uint8(id), []byte{0x80 | byte(12+(7*i)%21)}); err != nil {
							p.fail(err)
							return
						}
					}
					if err := c.track.WriteRTP(&packet); err != nil {
						p.fail(fmt.Errorf("write source %s: %w", c.identity, err))
						return
					}
					p.sent.Add(1)
				}
				s.queue = s.queue[:0]
			}
			tick++
		}
	}
}
