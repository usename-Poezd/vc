package rtc

import (
	"sync"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/transport/v5/packetio"
	"github.com/pion/webrtc/v4"

	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/livekit-server/pkg/sfu/rtpstats"
	"github.com/livekit/livekit-server/pkg/telemetry/prometheus"
	util "github.com/livekit/mediatransportutil"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/utils/mono"
)

// A slot has no upstream sender report: its clock belongs to the rewritten
// stream. Bind to the same RTCP buffer and report worker as regular downtracks.
type slotTrack struct {
	*webrtc.TrackLocalStaticRTP
	owner      *ParticipantImpl
	mu         sync.Mutex
	ssrc       uint32
	reader     *buffer.RTCPReader
	stats      *rtpstats.RTPStatsSender
	seq, stamp uint64
	at         int64
}

func (t *slotTrack) Bind(ctx webrtc.TrackLocalContext) (webrtc.RTPCodecParameters, error) {
	codec, err := t.TrackLocalStaticRTP.Bind(ctx)
	if err != nil {
		return codec, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	ssrc := uint32(ctx.SSRC())
	t.ssrc = ssrc
	stats := rtpstats.NewRTPStatsSender(rtpstats.RTPStatsParams{}, 512)
	stats.SetLogger(t.owner.GetLogger())
	stats.SetClockRate(codec.ClockRate)
	t.stats = stats
	t.seq, t.stamp, t.at = 0, 0, 0
	if rr, ok := t.owner.GetBufferFactory().GetOrNew(packetio.RTCPBufferPacket, ssrc).(*buffer.RTCPReader); ok {
		t.reader = rr
		rr.OnPacket(func(data []byte) {
			pkts, err := rtcp.Unmarshal(data)
			if err != nil {
				return
			}
			for _, pkt := range pkts {
				if report, ok := pkt.(*rtcp.ReceiverReport); ok {
					for _, block := range report.Reports {
						if block.SSRC == ssrc {
							if rtt, changed := stats.UpdateFromReceiverReport(block); changed {
								t.owner.UpdateMediaRTT(rtt)
							}
						}
					}
				}
			}
		})
	}
	return codec, nil
}

func (t *slotTrack) Unbind(ctx webrtc.TrackLocalContext) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.reader != nil {
		t.reader.OnPacket(nil)
		t.reader = nil
	}
	t.stats = nil
	return t.TrackLocalStaticRTP.Unbind(ctx)
}

func (t *slotTrack) write(pkt *rtp.Packet) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stats == nil || t.WriteRTP(pkt) != nil {
		return
	}
	t.seq += uint64(pkt.SequenceNumber - uint16(t.seq))
	t.stamp += uint64(pkt.Timestamp - uint32(t.stamp))
	t.at = mono.UnixNano()
	t.stats.Update(t.at, t.seq, t.stamp, pkt.Marker, pkt.Header.MarshalSize(), len(pkt.Payload), 0, false)
	country := t.owner.GetCountry()
	prometheus.IncrementPackets(country, prometheus.Outgoing, 1, false)
	prometheus.IncrementBytes(country, prometheus.Outgoing, uint64(pkt.MarshalSize()), false)
}

func (t *slotTrack) report() *rtcp.SenderReport {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stats == nil || t.at == 0 {
		return nil
	}
	ref := &livekit.RTCPSenderReportState{
		At: t.at, AtAdjusted: t.at, NtpTimestamp: uint64(util.ToNtpTime(time.Unix(0, t.at))),
		RtpTimestamp: uint32(t.stamp), RtpTimestampExt: t.stamp,
	}
	return t.stats.GetRtcpSenderReport(t.ssrc, ref, 0, false)
}

func (s *slotSession) reports() (packets []rtcp.Packet, chunks []rtcp.SourceDescriptionChunk) {
	for _, t := range s.tracks {
		if sr := t.report(); sr != nil {
			packets = append(packets, sr)
			chunks = append(chunks, rtcp.SourceDescriptionChunk{Source: sr.SSRC, Items: []rtcp.SourceDescriptionItem{
				{Type: rtcp.SDESCNAME, Text: t.StreamID()},
			}})
		}
	}
	return
}
