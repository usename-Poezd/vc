package rtc

import (
	"fmt"
	"sync"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/transport/v5/packetio"
	"github.com/pion/webrtc/v4"

	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/livekit-server/pkg/sfu/rtpstats"
	util "github.com/livekit/mediatransportutil"
	"github.com/livekit/protocol/livekit"
)

// ============================================================================
// Выходной трек и подключение RTCP Receiver Report
// ============================================================================

// При смене автора выход сохраняет отправителя, таймлайн и статистику.
type output struct {
	*webrtc.TrackLocalStaticRTP
	stats *rtpstats.RTPStatsSender

	// Смещения меняются только при переходе на другое поколение потока.
	clock struct {
		mu                  sync.Mutex
		stream, firstSeq    uint64
		seqOffset, tsOffset uint64
		lastInSeq, lastInTS uint64
		lastSeq, lastTS     uint64
		lastAt              int64
		duration            uint32
	}
}

// Вызывается из room.join при подключении участника к слотам.
func addSlotOutput(p types.LocalParticipant, id, stream string) (*output, error) {
	codec := webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2}
	track, err := webrtc.NewTrackLocalStaticRTP(codec, id, stream)
	if err != nil {
		return nil, err
	}
	stats := rtpstats.NewRTPStatsSender(rtpstats.RTPStatsParams{}, 512)
	stats.SetLogger(p.GetLogger())
	stats.SetClockRate(codec.ClockRate)
	out := &output{TrackLocalStaticRTP: track, stats: stats}

	attached := false
	defer func() {
		if !attached {
			stats.Stop()
		}
	}()

	sender, _, err := p.AddTrackLocal(out, types.AddTrackParams{})
	if err != nil {
		return nil, err
	}
	encodings := sender.GetParameters().Encodings
	if len(encodings) != 1 {
		return nil, fmt.Errorf("slot %s: expected one Opus encoding, got %d", id, len(encodings))
	}
	ssrc := uint32(encodings[0].SSRC)
	reader, ok := p.GetBufferFactory().GetOrNew(packetio.RTCPBufferPacket, ssrc).(*buffer.RTCPReader)
	if !ok {
		return nil, fmt.Errorf("slot %s: no RTCP reader for SSRC %d", id, ssrc)
	}

	reader.OnPacket(func(data []byte) {
		packets, err := rtcp.Unmarshal(data)
		if err != nil {
			return
		}
		for _, packet := range packets {
			rr, ok := packet.(*rtcp.ReceiverReport)
			if !ok {
				continue
			}
			for _, block := range rr.Reports {
				if block.SSRC != ssrc {
					continue
				}
				if rtt, changed := stats.UpdateFromReceiverReport(block); changed {
					p.UpdateMediaRTT(rtt)
				}
			}
		}
	})
	p.AddOnClose("audio:rr:"+id, func(types.LocalParticipant) {
		reader.OnPacket(nil)
		stats.Stop()
	})

	attached = true
	return out, nil
}

// ============================================================================
// Пересылка RTP и переписывание таймлайна при смене источника
// ============================================================================

// Вызывается из AudioTap в slots_room.go.
// Два микрофона могут писать в один слот при смене автора.
func (out *output) forward(pkt *buffer.ExtPacket, duration uint32) {
	t := &out.clock
	t.mu.Lock()
	defer t.mu.Unlock()

	inSeq, inTS := pkt.ExtSequenceNumber, pkt.ExtTimestamp
	switchStream := t.stream == 0 || pkt.StreamGeneration != t.stream

	var seq, ts uint64
	if pkt.IsOutOfOrder {
		if switchStream || inSeq <= t.firstSeq {
			return
		}
		seq, ts = inSeq-t.seqOffset, inTS-t.tsOffset
		if seq >= t.lastSeq || ts >= t.lastTS {
			return
		}
	} else {
		if pkt.Arrival < t.lastAt {
			return
		}
		if switchStream {
			if t.stream != 0 {
				gap := time.Duration(pkt.Arrival - t.lastAt)
				samples := uint64(gap/time.Second)*48000 + uint64(gap%time.Second)*48000/uint64(time.Second)
				seq = t.lastSeq + 1
				ts = t.lastTS + max(uint64(t.duration), samples)
			}
			t.stream, t.firstSeq = pkt.StreamGeneration, inSeq
			t.seqOffset, t.tsOffset = inSeq-seq, inTS-ts
		} else {
			if inSeq <= t.lastInSeq || inTS <= t.lastInTS {
				return
			}
			seq, ts = inSeq-t.seqOffset, inTS-t.tsOffset
		}
		t.lastInSeq, t.lastInTS = inSeq, inTS
		t.lastSeq, t.lastTS = seq, ts
		t.lastAt, t.duration = pkt.Arrival, duration
	}

	media := rtp.Packet{
		Header: rtp.Header{
			Version:        2,
			PayloadType:    pkt.Packet.PayloadType,
			Marker:         switchStream || pkt.Packet.Marker,
			SequenceNumber: uint16(seq),
			Timestamp:      uint32(ts),
		},
		Payload: pkt.Packet.Payload,
	}
	if out.WriteRTP(&media) != nil {
		return
	}
	out.stats.Update(
		pkt.Arrival, seq, ts, media.Marker,
		media.Header.MarshalSize(), len(media.Payload), 0, pkt.IsOutOfOrder,
	)
}

// ============================================================================
// Точка входа RTCP Sender Report из LiveKit
// ============================================================================

// Вызывается из ParticipantImpl.sendSenderReports в pkg/rtc/participant.go.
// Отчеты слотов нужны и при отсутствии обычных подписок.
func (t *TransportManager) slotReports() ([]rtcp.Packet, []rtcp.SourceDescriptionChunk) {
	transport := t.subscriber
	if t.params.UseSinglePeerConnection || t.params.UseOneShotSignallingMode {
		transport = t.publisher
	}

	var packets []rtcp.Packet
	var chunks []rtcp.SourceDescriptionChunk
	for _, sender := range transport.pc.GetSenders() {
		out, ok := sender.Track().(*output)
		if !ok {
			continue
		}
		encodings := sender.GetParameters().Encodings
		if len(encodings) == 0 {
			continue
		}

		out.clock.mu.Lock()
		ts, at := out.clock.lastTS, out.clock.lastAt
		out.clock.mu.Unlock()
		if out.stats == nil || at == 0 {
			continue
		}

		ssrc := uint32(encodings[0].SSRC)
		ref := &livekit.RTCPSenderReportState{
			At:              at,
			AtAdjusted:      at,
			NtpTimestamp:    uint64(util.ToNtpTime(time.Unix(0, at))),
			RtpTimestamp:    uint32(ts),
			RtpTimestampExt: ts,
		}
		if report := out.stats.GetRtcpSenderReport(ssrc, ref, 0, false); report != nil {
			packets = append(packets, report)
			chunks = append(chunks, rtcp.SourceDescriptionChunk{
				Source: ssrc,
				Items:  []rtcp.SourceDescriptionItem{{Type: rtcp.SDESCNAME, Text: out.StreamID()}},
			})
		}
	}
	return packets, chunks
}
