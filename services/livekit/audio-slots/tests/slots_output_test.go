package rtc

import (
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/pion/interceptor"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/rtc/types/typesfakes"
	"github.com/livekit/livekit-server/pkg/sfu"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/livekit-server/pkg/sfu/bwe"
	"github.com/livekit/livekit-server/pkg/sfu/pacer"
	"github.com/livekit/livekit-server/pkg/sfu/rtpstats"
	"github.com/livekit/livekit-server/pkg/sfu/sfufakes"
	"github.com/livekit/livekit-server/pkg/sfu/testutils"
	"github.com/livekit/livekit-server/pkg/testutils/vnettest"
	util "github.com/livekit/mediatransportutil"
	"github.com/livekit/mediatransportutil/pkg/codec"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
)

func outputPacket(stream, seq, ts uint64, at int64, late bool, tag byte) *buffer.ExtPacket {
	return &buffer.ExtPacket{
		Packet: &rtp.Packet{
			Header: rtp.Header{Version: 2, PayloadType: 111, SSRC: 987,
				SequenceNumber: uint16(seq), Timestamp: uint32(ts)},
			Payload: []byte{0xf8, 1, 2, tag},
		},
		StreamGeneration: stream, ExtSequenceNumber: seq, ExtTimestamp: ts,
		Arrival: at, IsOutOfOrder: late,
	}
}

func newTestOutput(t *testing.T, id string) *output {
	t.Helper()
	track, err := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{
		MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2,
	}, id, "audio:slots")
	require.NoError(t, err)
	stats := rtpstats.NewRTPStatsSender(rtpstats.RTPStatsParams{}, 512)
	stats.SetLogger(logger.GetLogger())
	stats.SetClockRate(48000)
	out := &output{TrackLocalStaticRTP: track, stats: stats}
	t.Cleanup(out.stats.Stop)
	return out
}

// Use the production RTCP collection path instead of recreating senderReport.
func newReportOutput(t *testing.T, id string) (*output, func() *rtcp.SenderReport) {
	t.Helper()
	out := newTestOutput(t, id)
	pc, _ := slotReportPC(t)
	sender, err := pc.AddTrack(out)
	require.NoError(t, err)
	ssrc := uint32(sender.GetParameters().Encodings[0].SSRC)
	tm := &TransportManager{subscriber: &PCTransport{pc: pc}}
	return out, func() *rtcp.SenderReport {
		reports, _ := tm.slotReports()
		for _, report := range reports {
			if sr, ok := report.(*rtcp.SenderReport); ok && sr.SSRC == ssrc {
				return sr
			}
		}
		return nil
	}
}

func TestAudioSlotTimelineSegments(t *testing.T) {
	out := newTestOutput(t, "timeline")
	wire := make(chan rtp.Packet, 1)
	bindSlot(t, out, 100, wire)
	base := time.Now().Add(-time.Second).UnixNano()
	cases := []struct {
		name            string
		stream, seq, ts uint64
		at              time.Duration
		duration        uint32
		late, marker    bool
		ok              bool
		wantSeq, wantTS uint64
		wantMarker      bool
	}{
		{name: "first late cannot start", stream: 41, seq: 5119, ts: 30040, late: true},
		{name: "first starts at zero", stream: 41, seq: 5120, ts: 31000, duration: 960, ok: true, wantMarker: true},
		{name: "same stream", stream: 41, seq: 5121, ts: 31960, at: 20 * time.Millisecond, duration: 960, ok: true, wantSeq: 1, wantTS: 960},
		{name: "loss preserves gap", stream: 41, seq: 5123, ts: 33880, at: 60 * time.Millisecond, duration: 960, ok: true, wantSeq: 3, wantTS: 2880},
		{name: "late timestamp cannot reach watermark", stream: 41, seq: 5122, ts: 33880, at: 65 * time.Millisecond, late: true},
		{name: "late sequence cannot reach watermark", stream: 41, seq: 5123, ts: 32920, at: 65 * time.Millisecond, late: true},
		{name: "late packet before first segment", stream: 41, seq: 5119, ts: 30040, at: 65 * time.Millisecond, late: true},
		{name: "late recovery", stream: 41, seq: 5122, ts: 32920, at: 70 * time.Millisecond, duration: 5760, late: true, ok: true, wantSeq: 2, wantTS: 1920},
		{name: "switch uses ordered arrival and duration", stream: 72, seq: 832, ts: 700000, at: 65 * time.Millisecond, duration: 960, ok: true, wantSeq: 4, wantTS: 3840, wantMarker: true},
		{name: "late cannot switch back", stream: 41, seq: 5124, ts: 34840, at: 75 * time.Millisecond, late: true},
		{name: "DTX preserves timestamps", stream: 72, seq: 833, ts: 701920, at: 105 * time.Millisecond, duration: 960, marker: true, ok: true, wantSeq: 5, wantTS: 5760, wantMarker: true},
		{name: "return to smaller generation", stream: 41, seq: 5124, ts: 34840, at: 110 * time.Millisecond, duration: 480, ok: true, wantSeq: 6, wantTS: 6720, wantMarker: true},
		{name: "previous segment late packet", stream: 41, seq: 5123, ts: 33880, at: 111 * time.Millisecond, late: true},
		{name: "segment start duplicate late", stream: 41, seq: 5124, ts: 34840, at: 112 * time.Millisecond, late: true},
		{name: "ordered duplicate", stream: 41, seq: 5124, ts: 34840, at: 113 * time.Millisecond},
		{name: "repeated timestamp", stream: 41, seq: 5125, ts: 34840, at: 114 * time.Millisecond},
		{name: "repeated sequence", stream: 41, seq: 5124, ts: 35800, at: 114 * time.Millisecond},
		{name: "backwards arrival", stream: 72, seq: 834, ts: 702880, at: 109 * time.Millisecond},
		{name: "late cannot advance sequence", stream: 41, seq: 5125, ts: 33880, at: 115 * time.Millisecond, late: true},
		{name: "late cannot advance timestamp", stream: 41, seq: 5125, ts: 35800, at: 115 * time.Millisecond, late: true},
		{name: "restart smaller clocks", stream: 73, seq: 1, ts: 1, at: 115 * time.Millisecond, duration: 960, ok: true, wantSeq: 7, wantTS: 7200, wantMarker: true},
		{name: "negative offsets stay constant", stream: 73, seq: 2, ts: 961, at: 135 * time.Millisecond, duration: 960, ok: true, wantSeq: 8, wantTS: 8160},
		{name: "long silence splice", stream: 99, seq: 0, ts: 0, at: 2140 * time.Millisecond, duration: 960, ok: true, wantSeq: 9, wantTS: 104400, wantMarker: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pkt := outputPacket(tc.stream, tc.seq, tc.ts, base+int64(tc.at), tc.late, 'a')
			pkt.Packet.Marker = tc.marker
			original := pkt.Packet.Clone()
			out.forward(pkt, tc.duration)
			require.Equal(t, original, pkt.Packet)
			if !tc.ok {
				empty(t, wire)
				return
			}
			media := receive(t, wire)
			require.Equal(t, uint16(tc.wantSeq), media.SequenceNumber)
			require.Equal(t, uint32(tc.wantTS), media.Timestamp)
			require.Equal(t, tc.wantMarker, media.Marker)
			require.Equal(t, pkt.Packet.Payload, media.Payload)

		})
	}
}

func TestAudioSlotTimelineWrap(t *testing.T) {
	out := newTestOutput(t, "timeline")
	wire := make(chan rtp.Packet, 1)
	bindSlot(t, out, 100, wire)
	base := time.Now().UnixNano()
	cases := []struct {
		stream, seq, ts uint64
		late            bool
		wantSeq, wantTS uint64
	}{
		{1, 100, 1000, false, 0, 0},
		{1, 100 + 65535, 1000 + (1 << 32) - 960, false, 65535, (1 << 32) - 960},
		{1, 100 + 65536, 1000 + (1 << 32), false, 65536, 1 << 32},
		{1, 100 + 65534, 1000 + (1 << 32) - 1920, true, 65534, (1 << 32) - 1920},
		{2, 1, 1, false, 65537, (1 << 32) + 960},
		{2, 2, 961, false, 65538, (1 << 32) + 1920},
		{1, 100 + 65537, 1000 + (1 << 32) + 960, false, 65539, (1 << 32) + 2880},
	}
	for _, tc := range cases {
		out.forward(outputPacket(tc.stream, tc.seq, tc.ts, base, tc.late, 'a'), 960)
		media := receive(t, wire)
		require.Equal(t, uint16(tc.wantSeq), media.SequenceNumber)
		require.Equal(t, uint32(tc.wantTS), media.Timestamp)

	}
}

// Блокируем синхронную запись Pion без копирования payload.
type slotWriteProbe struct {
	slotCapture
	entered chan<- rtp.Packet
	release <-chan struct{}
}

func (c slotWriteProbe) WriteStream() webrtc.TrackLocalWriter { return c }
func (c slotWriteProbe) WriteRTP(h *rtp.Header, payload []byte) (int, error) {
	c.entered <- rtp.Packet{Header: *h, Payload: payload}
	<-c.release
	return c.slotCapture.WriteRTP(h, payload)
}

func TestAudioSlotOutputSerializesBlockedSends(t *testing.T) {
	out, senderReport := newReportOutput(t, "blocked")
	wire := make(chan rtp.Packet, 2)
	entered := make(chan rtp.Packet, 2)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	ctx := slotWriteProbe{slotCapture: slotCapture{ssrc: 100, out: wire}, entered: entered, release: release}
	_, err := out.Bind(ctx)
	require.NoError(t, err)
	base := time.Now().Add(-time.Second).UnixNano()
	first := outputPacket(41, 500, 30000, base, false, 'a')
	require.NoError(t, first.Packet.SetExtension(3, []byte{1, 2, 3}))
	first.Packet.CSRC = []uint32{123}
	original := first.Packet.Clone()
	firstDone := make(chan struct{})
	go func() { out.forward(first, 960); close(firstDone) }()
	writing := receive(t, entered)
	require.True(t, &writing.Payload[0] == &first.Packet.Payload[0])
	require.Empty(t, writing.CSRC)
	require.False(t, writing.Extension)
	require.Equal(t, uint16(0), writing.SequenceNumber)

	secondStarted, secondDone := make(chan struct{}), make(chan struct{})
	go func() {
		close(secondStarted)
		out.forward(outputPacket(72, 1, 1, base+int64(5*time.Millisecond), false, 'b'), 960)
		close(secondDone)
	}()
	<-secondStarted
	reports := make(chan *rtcp.SenderReport, 1)
	reportStarted := make(chan struct{})
	go func() { close(reportStarted); reports <- senderReport() }()
	<-reportStarted

	neighbor := newTestOutput(t, "neighbor")
	neighborWire := make(chan rtp.Packet, 1)
	bindSlot(t, neighbor, 101, neighborWire)
	neighbor.forward(outputPacket(41, 500, 30000, base, false, 'a'), 960)
	require.Equal(t, uint32(101), receive(t, neighborWire).SSRC)
	empty(t, reports)
	empty(t, wire)
	empty(t, entered)

	unblock()
	<-firstDone
	<-secondDone
	one, two := receive(t, wire), receive(t, wire)
	require.Equal(t, byte('a'), one.Payload[3])
	require.Equal(t, byte('b'), two.Payload[3])
	require.Equal(t, uint16(1), two.SequenceNumber)
	require.Equal(t, uint32(960), two.Timestamp)
	require.True(t, two.Marker)
	require.Equal(t, original, first.Packet)
	report := receive(t, reports)
	require.NotNil(t, report)
	require.Contains(t, []uint32{1, 2}, report.PacketCount)
	// Статистика может обновиться после senderReport, но timestamp и arrival
	// должны относиться к одной завершённой отправке.
	firstError := slotReportClockError(report, 0, base)
	secondError := slotReportClockError(report, 960, base+int64(5*time.Millisecond))
	require.True(t, (firstError >= -2 && firstError <= 2) || (secondError >= -2 && secondError <= 2))
}

func TestAudioSlotOutputConcurrentSources(t *testing.T) {
	out, senderReport := newReportOutput(t, "concurrent")
	const count = 32
	wire := make(chan rtp.Packet, count)
	bindSlot(t, out, 100, wire)
	at := time.Now().Add(-time.Second).UnixNano()
	start := make(chan struct{})
	var writers sync.WaitGroup
	for i := range count {
		writers.Go(func() {
			<-start
			out.forward(outputPacket(uint64(i+1), 500, 30000, at, false, byte(i)), 960)
		})
	}
	close(start)
	writers.Wait()
	seen := make(map[byte]bool, count)
	for i := range count {
		pkt := receive(t, wire)
		require.Equal(t, uint16(i), pkt.SequenceNumber)
		require.Equal(t, uint32(i*960), pkt.Timestamp)
		require.True(t, pkt.Marker)
		require.False(t, seen[pkt.Payload[3]])
		seen[pkt.Payload[3]] = true
	}
	report := senderReport()
	require.NotNil(t, report)
	require.Equal(t, uint32(count), report.PacketCount)
	assertSlotReportClock(t, report, (count-1)*960, at)
}

type slotFailCapture struct{ slotCapture }

func (c slotFailCapture) WriteStream() webrtc.TrackLocalWriter { return c }
func (c slotFailCapture) WriteRTP(h *rtp.Header, payload []byte) (int, error) {
	if payload[3] == 'x' {
		return 0, errors.New("test write failed")
	}
	return c.slotCapture.WriteRTP(h, payload)
}

func TestAudioSlotOutputWriteErrorsKeepClock(t *testing.T) {
	out, senderReport := newReportOutput(t, "errors")
	wire := make(chan rtp.Packet, 4)
	_, err := out.Bind(slotFailCapture{slotCapture{ssrc: 111, out: wire}})
	require.NoError(t, err)
	base := time.Now().Add(-time.Second).UnixNano()
	out.forward(outputPacket(1, 500, 10000, base, false, 'x'), 960)
	require.Nil(t, senderReport(), "failed first write must not initialize sender stats")
	out.forward(outputPacket(2, 1, 1, base+int64(5*time.Millisecond), false, 'a'), 960)
	pkt := receive(t, wire)
	require.Equal(t, uint16(1), pkt.SequenceNumber)
	require.Equal(t, uint32(960), pkt.Timestamp)
	require.True(t, pkt.Marker)
	out.forward(outputPacket(2, 2, 961, base+int64(25*time.Millisecond), false, 'x'), 960)
	failedReport := senderReport()
	require.NotNil(t, failedReport)
	require.Equal(t, uint32(1), failedReport.PacketCount)
	assertSlotReportClock(t, failedReport, 1920, base+int64(25*time.Millisecond))
	out.forward(outputPacket(2, 3, 1921, base+int64(45*time.Millisecond), false, 'b'), 960)
	pkt = receive(t, wire)
	require.Equal(t, uint16(3), pkt.SequenceNumber)
	require.Equal(t, uint32(2880), pkt.Timestamp)
	report := senderReport()
	require.NotNil(t, report)
	require.Equal(t, uint32(2), report.PacketCount)
	require.Equal(t, uint32(2*(12+4)), report.OctetCount)
	empty(t, wire)
}

func slotReportClockError(report *rtcp.SenderReport, ts uint64, at int64) int32 {
	elapsed := util.NtpTime(report.NTPTime).Time().UnixNano() - at
	want := uint32(ts + uint64(elapsed)*48000/uint64(time.Second))
	return int32(report.RTPTime - want)
}

func assertSlotReportClock(t *testing.T, report *rtcp.SenderReport, ts uint64, at int64) {
	t.Helper()
	require.InDelta(t, 0, slotReportClockError(report, ts, at), 2, "SR must extrapolate from packet arrival and output timestamp")
}

func TestAudioSlotSenderReportAnchors(t *testing.T) {

	out, senderReport := newReportOutput(t, "reports")
	require.Nil(t, senderReport())

	// Pion учитывает успешные записи и без Bind.
	base := time.Now().Add(-time.Second).UnixNano()
	out.forward(outputPacket(1, 500, 10000, base, false, 'a'), 960)
	report := senderReport()
	require.NotNil(t, report)
	require.Equal(t, uint32(1), report.PacketCount)
	assertSlotReportClock(t, report, 0, base)

	wire := make(chan rtp.Packet, 8)
	ctx := slotCapture{ssrc: 100, out: wire}
	stats := out.stats
	_, err := out.Bind(ctx)
	require.NoError(t, err)
	out.forward(outputPacket(1, 502, 11920, base+int64(40*time.Millisecond), false, 'c'), 960)
	require.Equal(t, uint16(2), receive(t, wire).SequenceNumber)
	out.forward(outputPacket(1, 501, 10960, base+int64(60*time.Millisecond), true, 'b'), 5760)
	late := receive(t, wire)
	require.Equal(t, uint16(1), late.SequenceNumber)
	require.Equal(t, uint32(960), late.Timestamp)
	require.False(t, late.Marker)
	report = senderReport()
	require.NotNil(t, report)
	require.Equal(t, uint32(3), report.PacketCount)
	assertSlotReportClock(t, report, 1920, base+int64(40*time.Millisecond))
	require.Equal(t, uint32(1), out.stats.ToProto().PacketsOutOfOrder)

	out.forward(outputPacket(2, 1, 1, base+int64(45*time.Millisecond), false, 'd'), 960)
	splice := receive(t, wire)
	require.Equal(t, uint16(3), splice.SequenceNumber)
	require.Equal(t, uint32(2880), splice.Timestamp, "late packet duration must not affect splice")
	report = senderReport()
	require.NotNil(t, report)
	require.Equal(t, uint32(4), report.PacketCount)
	assertSlotReportClock(t, report, 2880, base+int64(45*time.Millisecond))

	require.NoError(t, out.Unbind(ctx))
	require.Same(t, stats, out.stats)
	_, err = out.Bind(ctx)
	require.NoError(t, err)
	out.forward(outputPacket(1, 503, 12880, base+int64(65*time.Millisecond), false, 'e'), 960)
	resumed := receive(t, wire)
	require.Equal(t, uint16(4), resumed.SequenceNumber)
	require.Equal(t, uint32(3840), resumed.Timestamp)
	require.Equal(t, uint32(5), senderReport().PacketCount)
	require.Same(t, stats, out.stats)
}

func TestAudioSlotSenderReportWrap(t *testing.T) {
	out, senderReport := newReportOutput(t, "wrap")
	base := time.Now().Add(-time.Second).UnixNano()
	out.forward(outputPacket(1, 100, 1000, base, false, 'a'), 960)
	out.forward(outputPacket(1, 101, 1000+(1<<32)-960, base+int64(time.Millisecond), false, 'b'), 960)
	report := senderReport()
	require.NotNil(t, report)
	require.Equal(t, uint32(2), report.PacketCount)
	assertSlotReportClock(t, report, (1<<32)-960, base+int64(time.Millisecond))
}

func TestAudioSlotReceiverReportsAndClose(t *testing.T) {
	for _, bind := range []bool{false, true} {
		t.Run(fmt.Sprintf("bound=%t", bind), func(t *testing.T) {
			r := testRoom(t)
			p := slotParticipant(t, "receiver", true)
			require.NoError(t, r.join(p, &livekit.JoinResponse{}))
			outs := r.outputs[p]
			senders := p.TransportManager.subscriber.pc.GetSenders()
			require.Len(t, senders, slotCount)
			readers := make([]*buffer.RTCPReader, slotCount)
			blocks := make([]rtcp.ReceptionReport, slotCount)
			slotIndexes := make(map[uint32]int, slotCount)
			base := time.Now().Add(-time.Second).UnixNano()
			for i, sender := range senders {
				out, ok := sender.Track().(*output)
				require.True(t, ok)
				require.Contains(t, outs, out)
				ssrc := uint32(sender.GetParameters().Encodings[0].SSRC)
				slotIndexes[ssrc] = i
				reader := p.GetBufferFactory().GetRTCPReader(ssrc)
				require.NotNil(t, reader, "RR reader must exist before Bind")
				readers[i] = reader
				blocks[i] = rtcp.ReceptionReport{SSRC: ssrc, LastSequenceNumber: 1, TotalLost: 1, Jitter: uint32(480 * (i + 1))}
				if bind {
					bindSlot(t, out, webrtc.SSRC(ssrc), make(chan rtp.Packet, 4))
				}
			}
			// В составном RTCP учитываем только блоки с SSRC слота,
			// независимо от типа соседних пакетов и SSRC клиента.
			marshal := func() []byte {
				t.Helper()
				raw, err := rtcp.Marshal([]rtcp.Packet{
					&rtcp.PictureLossIndication{SenderSSRC: 888, MediaSSRC: blocks[0].SSRC},
					&rtcp.ReceiverReport{SSRC: 999, Reports: append([]rtcp.ReceptionReport{{SSRC: 12345, Jitter: 9999}}, blocks...)},
				})
				require.NoError(t, err)
				return raw
			}
			raw := marshal()
			for _, reader := range readers {
				_, err := reader.Write(raw)
				require.NoError(t, err)
			}
			for _, out := range outs {
				require.Nil(t, out.stats.ToProto(), "RR before RTP must not initialize stats")
				out.forward(outputPacket(41, 500, 10000, base, false, 'a'), 960)
				out.forward(outputPacket(72, 1, 1, base+int64(20*time.Millisecond), false, 'b'), 960)
			}
			for i, reader := range readers {
				_, err := reader.Write([]byte{0xff})
				require.NoError(t, err)
				_, err = reader.Write(raw)
				require.NoError(t, err)
				out := senders[i].Track().(*output)
				stats := out.stats.ToProto()
				require.NotNil(t, stats)
				require.Equal(t, uint32(1), stats.PacketsLost)
				require.InDelta(t, float64(i+1)*10000, stats.JitterCurrent, 0.001)
			}
			reports, chunks := p.TransportManager.slotReports()
			require.Len(t, reports, slotCount)
			require.Len(t, chunks, slotCount)
			for i, report := range reports {
				sr := report.(*rtcp.SenderReport)
				require.Equal(t, uint32(2), sr.PacketCount)
				require.Equal(t, sr.SSRC, chunks[i].Source)
				index, ok := slotIndexes[sr.SSRC]
				require.True(t, ok)
				require.Equal(t, []rtcp.SourceDescriptionItem{{Type: rtcp.SDESCNAME, Text: senders[index].Track().StreamID()}}, chunks[i].Items)
				assertSlotReportClock(t, sr, 960, base+int64(20*time.Millisecond))
				blocks[index].LastSenderReport = uint32(sr.NTPTime >> 16)
			}
			// LiveKit ограничивает частоту обновления RTT с момента входа.
			p.lock.Lock()
			p.rttUpdatedAt = time.Now().Add(-rttUpdateInterval)
			p.lock.Unlock()
			time.Sleep(2 * time.Millisecond)
			raw = marshal()
			for i, reader := range readers {
				_, err := reader.Write(raw)
				require.NoError(t, err)
				require.Positive(t, senders[i].Track().(*output).stats.GetRtt())
			}
			p.lock.Lock()
			rtt := p.lastRTT
			p.lock.Unlock()
			require.Positive(t, rtt)
			require.NoError(t, p.Close(true, types.ParticipantCloseReasonClientRequestLeave, false))
			<-p.CloseDone()
			for i, out := range outs {
				require.False(t, out.stats.IsActive())
				before := out.stats.ToProto().PacketsLost
				blocks[i].TotalLost = 9
				_, _ = readers[i].Write(marshal())
				require.Equal(t, before, out.stats.ToProto().PacketsLost)
			}
		})
	}
}

// Перехватываем первую RTCP-пачку Pion и останавливаем worker через EOF.
type slotReportInterceptor struct {
	interceptor.NoOp
	batches chan []rtcp.Packet
}

func (c *slotReportInterceptor) NewInterceptor(string) (interceptor.Interceptor, error) {
	return c, nil
}
func (c *slotReportInterceptor) BindRTCPWriter(interceptor.RTCPWriter) interceptor.RTCPWriter {
	return interceptor.RTCPWriterFunc(func(packets []rtcp.Packet, _ interceptor.Attributes) (int, error) {
		raw, err := rtcp.Marshal(packets)
		if err != nil {
			return 0, err
		}
		copy, err := rtcp.Unmarshal(raw)
		if err != nil {
			return 0, err
		}
		c.batches <- copy
		return 0, io.EOF
	})
}

func slotReportPC(t *testing.T) (*webrtc.PeerConnection, <-chan []rtcp.Packet) {
	t.Helper()
	capture := &slotReportInterceptor{batches: make(chan []rtcp.Packet, 2)}
	registry := &interceptor.Registry{}
	registry.Add(capture)
	hosts := vnettest.NewHosts(t)
	pc, err := webrtc.NewAPI(webrtc.WithInterceptorRegistry(registry), webrtc.WithSettingEngine(vnettest.NewSettingEngine(hosts.OfferNet))).NewPeerConnection(webrtc.Configuration{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pc.Close()) })
	return pc, capture.batches
}

type slotNullBWE struct{ *bwe.NullBWE }

func (slotNullBWE) Type() bwe.BWEType { return bwe.BWETypeNone }

// Настоящий видео-DownTrack проверяет смешанную RTCP-пачку без подмены отчёта.
func slotReportVideo(t *testing.T, pc *webrtc.PeerConnection) *sfu.DownTrack {
	t.Helper()
	video := webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000},
		PayloadType:        96,
	}
	rcv := &sfufakes.FakeTrackReceiver{}
	rcv.TrackIDReturns("video")
	rcv.StreamIDReturns("video-stream")
	rcv.CodecReturns(video)
	rcv.TrackInfoReturns(&livekit.TrackInfo{})
	rcv.CodecStateReturns(sfu.ReceiverCodecStateNormal)
	rcv.AddOnReadyCalls(func(f func()) { f() })
	rcv.ReadRTPReturns(0, io.EOF)
	factory := buffer.NewFactoryOfBufferFactory(500, 200).CreateBufferFactory()
	p := pacer.NewPassThrough(logger.GetLogger(), slotNullBWE{&bwe.NullBWE{}})
	t.Cleanup(p.Stop)
	dt, err := sfu.NewDownTrack(sfu.DownTrackParams{
		Codecs: []webrtc.RTPCodecParameters{video}, Receiver: rcv,
		BufferFactory: factory, Pacer: p, Logger: logger.GetLogger(),
		Listener: &sfufakes.FakeDownTrackListener{}, StreamID: "video-stream", MaxTrack: 512,
	})
	require.NoError(t, err)
	t.Cleanup(func() { dt.CloseWithFlush(false, true) })
	tr, err := pc.AddTransceiverFromTrack(dt, webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionSendonly})
	require.NoError(t, err)
	dt.SetTransceiver(tr)
	ssrc := tr.Sender().GetParameters().Encodings[0].SSRC
	_, err = dt.Bind(slotVideoCapture{slotCapture{ssrc: ssrc, out: make(chan rtp.Packet, 4)}})
	require.NoError(t, err)
	dt.SetConnected()
	var rates sfu.Bitrates
	rates[0][0] = 100000
	rcv.GetLayeredBitrateReturns([]int32{0}, rates)
	dt.UpTrackMaxPublishedLayerChange(0)
	dt.SetMaxSpatialLayer(0)
	require.Equal(t, int32(0), dt.AllocateOptimal(false, false).TargetLayer.Spatial)
	pkt, err := testutils.GetTestExtPacketVP8(&testutils.TestExtPacketParams{
		SequenceNumber: 5000, Timestamp: 180000, SSRC: 333,
		PayloadType: 96, PayloadSize: 50, IsKeyFrame: true, Marker: true,
	}, &codec.VP8{FirstByte: 0x10, S: true, PictureID: 1, IsKeyFrame: true})
	require.NoError(t, err)
	pkt.Arrival = time.Now().UnixNano()
	require.Equal(t, int32(1), dt.WriteRTP(pkt, 0))
	require.NoError(t, dt.HandleRTCPSenderReportData(96, 0, &livekit.RTCPSenderReportState{
		At: pkt.Arrival, AtAdjusted: pkt.Arrival,
		NtpTimestamp: uint64(util.ToNtpTime(time.Unix(0, pkt.Arrival))),
		RtpTimestamp: pkt.Packet.Timestamp, RtpTimestampExt: pkt.ExtTimestamp,
	}))
	return dt
}

func TestAudioSlotRTCPWorkerTransportModes(t *testing.T) {
	for _, mode := range []string{"dual", "single", "one-shot"} {
		for _, scenario := range []string{"slots only", "slots and video", "video only"} {
			t.Run(mode+"/"+scenario, func(t *testing.T) {
				pub, pubReports := slotReportPC(t)
				sub, subReports := slotReportPC(t)
				tm := &TransportManager{
					params:    TransportManagerParams{UseSinglePeerConnection: mode == "single", UseOneShotSignallingMode: mode == "one-shot"},
					publisher: &PCTransport{pc: pub}, subscriber: &PCTransport{pc: sub},
				}
				selected, wrong, batches, other := sub, pub, subReports, pubReports
				if mode != "dual" {
					selected, wrong, batches, other = pub, sub, pubReports, subReports
				}
				p := &ParticipantImpl{
					params: ParticipantParams{Logger: logger.GetLogger()}, subLogger: logger.GetLogger(),
					TransportManager:    tm,
					SubscriptionManager: &SubscriptionManager{subscriptions: make(map[livekit.TrackID]*mediaTrackSubscription)},
				}
				p.state.Store(livekit.ParticipantInfo_ACTIVE)
				want := make(map[uint32]string)
				base := time.Now().Add(-time.Second).UnixNano()
				if scenario != "video only" {
					for i := range slotCount {
						out := newTestOutput(t, fmt.Sprintf("slot-%d", i))
						sender, err := selected.AddTrack(out)
						require.NoError(t, err)
						ssrc := uint32(sender.GetParameters().Encodings[0].SSRC)
						out.forward(outputPacket(41, 500, 10000, base, false, 'a'), 960)
						want[ssrc] = "audio:slots"
					}
					// Слот другого PeerConnection не должен попасть в отчёты.
					decoy := newTestOutput(t, "wrong-transport")
					_, err := wrong.AddTrack(decoy)
					require.NoError(t, err)
					decoy.forward(outputPacket(41, 500, 10000, base, false, 'x'), 960)
				}
				if scenario != "slots only" {
					dt := slotReportVideo(t, selected)
					st := &typesfakes.FakeSubscribedTrack{}
					st.DownTrackReturns(dt)
					subscription := newMediaTrackSubscription("listener", "video", logger.GetLogger())
					subscription.setSubscribedTrack(st)
					p.SubscriptionManager.subscriptions["video"] = subscription
					want[dt.SSRC()] = "video-stream"
				}
				finished := make(chan struct{})
				go func() { p.subscriberRTCPWorker(); close(finished) }()
				packets := receive(t, batches)
				select {
				case <-finished:
				case <-time.After(time.Second):
					t.Fatal("RTCP worker did not stop on EOF")
				}
				seen := make(map[uint32]int)
				cnames := make(map[uint32]string)
				for _, packet := range packets {
					switch packet := packet.(type) {
					case *rtcp.SenderReport:
						seen[packet.SSRC]++
						require.Equal(t, uint32(1), packet.PacketCount)
					case *rtcp.SourceDescription:
						for _, chunk := range packet.Chunks {
							for _, item := range chunk.Items {
								if item.Type != rtcp.SDESCNAME {
									continue
								}
								_, duplicate := cnames[chunk.Source]
								require.False(t, duplicate)
								cnames[chunk.Source] = item.Text
							}
						}
					}
				}
				require.Equal(t, want, cnames)
				require.Len(t, seen, len(want))
				for ssrc := range want {
					require.Equal(t, 1, seen[ssrc], "each physical sender must be reported once")
				}
				empty(t, other)
				empty(t, batches)
			})
		}
	}
}
