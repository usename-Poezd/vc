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
	"github.com/livekit/protocol/logger"
)

// При смене автора выход сохраняет отправителя, часы и статистику.
type output struct {
	*webrtc.TrackLocalStaticRTP
	clock timeline
	stats *rtpstats.RTPStatsSender
}

func newSlotOutput(id, stream string, log logger.Logger) (*output, error) {
	codec := webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2}
	track, err := webrtc.NewTrackLocalStaticRTP(codec, id, stream)
	if err != nil {
		return nil, err
	}
	stats := rtpstats.NewRTPStatsSender(rtpstats.RTPStatsParams{}, 512)
	stats.SetLogger(log)
	stats.SetClockRate(codec.ClockRate)
	return &output{TrackLocalStaticRTP: track, stats: stats}, nil
}

func addSlotOutput(p types.LocalParticipant, out *output) error {
	sender, _, err := p.AddTrackLocal(out, types.AddTrackParams{})
	if err != nil {
		return err
	}
	encodings := sender.GetParameters().Encodings
	if len(encodings) != 1 {
		return fmt.Errorf("slot %s: expected one Opus encoding, got %d", out.ID(), len(encodings))
	}
	ssrc := uint32(encodings[0].SSRC)
	reader, ok := p.GetBufferFactory().GetOrNew(packetio.RTCPBufferPacket, ssrc).(*buffer.RTCPReader)
	if !ok {
		return fmt.Errorf("slot %s: no RTCP reader for SSRC %d", out.ID(), ssrc)
	}
	stats := out.stats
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
	p.AddOnClose("audio:rr:"+out.ID(), func(types.LocalParticipant) {
		reader.OnPacket(nil)
		stats.Stop()
	})
	return nil
}

// Два микрофона могут писать в один слот при смене автора.
func (out *output) forward(pkt *buffer.ExtPacket, duration uint32) {
	out.clock.mu.Lock()
	defer out.clock.mu.Unlock()

	var media rtp.Packet
	seq, ts, ok := out.clock.rewrite(pkt, duration, &media)
	if !ok || out.WriteRTP(&media) != nil {
		return
	}
	out.stats.Update(pkt.Arrival, seq, ts, media.Marker,
		media.Header.MarshalSize(), len(media.Payload), 0, pkt.IsOutOfOrder)
}

func slotSenderReport(stats *rtpstats.RTPStatsSender, ssrc uint32, lastTS uint64, lastAt int64) *rtcp.SenderReport {
	if stats == nil || lastAt == 0 {
		return nil
	}
	ref := &livekit.RTCPSenderReportState{
		At:              lastAt,
		AtAdjusted:      lastAt,
		NtpTimestamp:    uint64(util.ToNtpTime(time.Unix(0, lastAt))),
		RtpTimestamp:    uint32(lastTS),
		RtpTimestampExt: lastTS,
	}
	return stats.GetRtcpSenderReport(ssrc, ref, 0, false)
}

func (out *output) senderReport(ssrc uint32) *rtcp.SenderReport {
	out.clock.mu.Lock()
	ts, at := out.clock.lastTS, out.clock.lastAt
	out.clock.mu.Unlock()
	return slotSenderReport(out.stats, ssrc, ts, at)
}

// Отчёты слотов нужны и при отсутствии обычных подписок.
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
		ssrc := uint32(encodings[0].SSRC)
		if report := out.senderReport(ssrc); report != nil {
			packets = append(packets, report)
			chunks = append(chunks, rtcp.SourceDescriptionChunk{
				Source: ssrc,
				Items:  []rtcp.SourceDescriptionItem{{Type: rtcp.SDESCNAME, Text: out.StreamID()}},
			})
		}
	}
	return packets, chunks
}

// Смещения меняются только при переходе на другое поколение потока.
type timeline struct {
	mu                  sync.Mutex
	stream, firstSeq    uint64
	seqOffset, tsOffset uint64
	lastSeq, lastTS     uint64
	lastAt              int64
	duration            uint32
}

// Вызывающий удерживает mu до конца записи и учёта пакета.
func (t *timeline) rewrite(pkt *buffer.ExtPacket, duration uint32, out *rtp.Packet) (seq, ts uint64, ok bool) {
	inSeq, inTS := pkt.ExtSequenceNumber, pkt.ExtTimestamp
	first := t.stream == 0
	start := first || pkt.StreamGeneration != t.stream

	if pkt.IsOutOfOrder {
		if start || inSeq <= t.firstSeq {
			return 0, 0, false
		}
		seq, ts = inSeq-t.seqOffset, inTS-t.tsOffset
		if seq >= t.lastSeq || ts >= t.lastTS {
			return 0, 0, false
		}
	} else {
		if pkt.Arrival < t.lastAt {
			return 0, 0, false
		}
		if start {
			if !first {
				gap := time.Duration(pkt.Arrival - t.lastAt)
				samples := uint64(gap/time.Second)*48000 + uint64(gap%time.Second)*48000/uint64(time.Second)
				seq = t.lastSeq + 1
				ts = t.lastTS + max(uint64(t.duration), samples)
			}
			t.stream, t.firstSeq = pkt.StreamGeneration, inSeq
			t.seqOffset, t.tsOffset = inSeq-seq, inTS-ts
		} else {
			if inSeq <= t.lastSeq+t.seqOffset || inTS <= t.lastTS+t.tsOffset {
				return 0, 0, false
			}
			seq, ts = inSeq-t.seqOffset, inTS-t.tsOffset
		}
		t.lastSeq, t.lastTS = seq, ts
		t.lastAt, t.duration = pkt.Arrival, duration
	}

	*out = rtp.Packet{
		Header: rtp.Header{
			Version: 2, PayloadType: pkt.Packet.PayloadType, Marker: start || pkt.Packet.Marker,
			SequenceNumber: uint16(seq), Timestamp: uint32(ts),
		},
		Payload: pkt.Packet.Payload,
	}
	return seq, ts, true
}
