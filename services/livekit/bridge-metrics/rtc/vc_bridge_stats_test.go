package rtc

import (
	"context"
	"sync"
	"testing"
	"time"

	piondc "github.com/pion/datachannel"
	"github.com/pion/rtp"
	"github.com/pion/transport/v5/packetio"
	"github.com/pion/webrtc/v4"
	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/sfu"
	"github.com/livekit/livekit-server/pkg/sfu/datachannel"
	"github.com/livekit/livekit-server/pkg/telemetry"
	"github.com/livekit/livekit-server/pkg/testutils/vnettest"
	"github.com/livekit/protocol/datatrack"
	"github.com/livekit/protocol/livekit"
)

// room_test.go initializes the process registry once. Never reset shared counters.
func vcRTCBytes(t *testing.T) map[string]uint64 {
	t.Helper()
	result := map[string]uint64{"incoming": 0, "outgoing": 0}
	for _, direction := range []string{"incoming", "outgoing"} {
		for _, network := range []string{"local", "internal", "external"} {
			result[direction+":"+network] = 0
		}
	}
	families, err := prom.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "livekit_packet_bytes" && family.GetName() != "vc_bridge_bytes_total" {
			continue
		}
		for _, metric := range family.Metric {
			var direction, network string
			for _, label := range metric.Label {
				switch label.GetName() {
				case "direction":
					direction = label.GetValue()
				case "network":
					network = label.GetValue()
				}
			}
			key := direction
			if family.GetName() == "vc_bridge_bytes_total" {
				key += ":" + network
			}
			result[key] += uint64(metric.GetCounter().GetValue())
		}
	}
	return result
}

type vcRTCListener struct {
	types.NullParticipantTelemetryListener
	svc telemetry.TelemetryService
}

func (l *vcRTCListener) OnTrackStats(key telemetry.StatsKey, stat *livekit.AnalyticsStat) {
	l.svc.TrackStats("RM_vc_rtc", "vc-rtc", key, stat)
}

func vcRTCRequireBytes(t *testing.T, before, want map[string]uint64) {
	t.Helper()
	after := vcRTCBytes(t)
	for key, baseline := range before {
		require.GreaterOrEqual(t, after[key], baseline, key)
		require.Equal(t, want[key], after[key]-baseline, key)
	}
}

func vcRTCService(t *testing.T) (telemetry.TelemetryService, func()) {
	t.Helper()
	node, err := routing.NewLocalNode(nil)
	require.NoError(t, err)
	svc := telemetry.NewTelemetryService(nil, telemetry.NewAnalyticsService(nil, node))
	stop := sync.OnceFunc(svc.Stop)
	t.Cleanup(stop)
	return svc, stop
}

func vcRTCParticipant(t *testing.T, identity livekit.ParticipantIdentity, network string, svc telemetry.TelemetryService) *ParticipantImpl {
	t.Helper()
	p := slotParticipant(t, identity, true)
	// Adapt the existing real-Pion fixture before installing the first measured listener.
	p.params.BridgeNetwork = network
	p.setTelemetryListener(&vcRTCListener{svc: svc})
	return p
}

func vcRTCWaitStopped(t *testing.T, stopped <-chan struct{}) {
	t.Helper()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("signal stats did not finish their final report")
	}
}

func TestVCBridgeSignalStatsResetAndFinalStop(t *testing.T) {
	before := vcRTCBytes(t)
	svc, stop := vcRTCService(t)
	stats := NewBytesSignalStats(context.Background(), svc)
	t.Cleanup(func() {
		stats.Stop()
		if stats.stopped != nil {
			vcRTCWaitStopped(t, stats.stopped)
		}
	})
	stats.SetBridgeNetwork("internal")
	stats.ResolveRoom(&livekit.Room{Sid: "RM_signal_old", Name: "signal-old"})
	stats.ResolveParticipant(&livekit.ParticipantInfo{Sid: "PA_signal_old", Identity: "bridge:signal"})
	oldStopped := stats.stopped
	stats.AddBytes(17, false)
	stats.AddBytes(23, true)
	stats.Reset()
	vcRTCWaitStopped(t, oldStopped)

	// Reset moves this same connection to new SIDs, without changing its class.
	stats.ResolveParticipant(&livekit.ParticipantInfo{Sid: "PA_signal_new", Identity: "bridge:signal"})
	stats.ResolveRoom(&livekit.Room{Sid: "RM_signal_new", Name: "signal-new"})
	stats.AddBytes(31, false)
	stats.AddBytes(37, true)
	stopped := stats.stopped
	stats.Stop()
	vcRTCWaitStopped(t, stopped)
	stats.Stop()
	stats.Report() // Neither an extra tick nor repeated Stop may count the final delta twice.
	// No ParticipantJoined was sent: both final reports must survive without a worker.
	stop()
	vcRTCRequireBytes(t, before, map[string]uint64{
		"incoming": 48, "outgoing": 60,
		"incoming:internal": 48, "outgoing:internal": 60,
	})
}

// Connect real Pion channels to a participant's real transport writers. The read
// side enters the same publisher callbacks used by PCTransport's detached reader.
type vcRTCChannels struct {
	reliable, track *webrtc.DataChannel
	received        map[string]chan []byte
	handled         map[string]chan struct{}
}

func vcRTCConnectChannels(t *testing.T, p *ParticipantImpl) *vcRTCChannels {
	t.Helper()
	hosts := vnettest.NewHosts(t)
	client := vnettest.NewPeerConnection(t, vnettest.PCConfig{Net: hosts.AnswerNet})
	settings := vnettest.NewSettingEngine(hosts.OfferNet)
	settings.DetachDataChannels()
	server, err := webrtc.NewAPI(webrtc.WithSettingEngine(settings)).NewPeerConnection(webrtc.Configuration{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Close() })
	channels := &vcRTCChannels{
		received: map[string]chan []byte{},
		handled:  map[string]chan struct{}{},
	}
	for _, label := range []string{ReliableDataChannel, DataTrackDataChannel} {
		channels.received[label] = make(chan []byte, 8)
		channels.handled[label] = make(chan struct{}, 8)
	}
	clientChannels := make(chan *webrtc.DataChannel, 2)
	client.OnDataChannel(func(dc *webrtc.DataChannel) {
		dc.OnMessage(func(msg webrtc.DataChannelMessage) {
			channels.received[dc.Label()] <- append([]byte(nil), msg.Data...)
		})
		dc.OnOpen(func() { clientChannels <- dc })
	})
	type detached struct {
		dc  *webrtc.DataChannel
		raw piondc.ReadWriteCloserDeadliner
		err error
	}
	opened := make(chan detached, 2)
	for _, label := range []string{ReliableDataChannel, DataTrackDataChannel} {
		dc, err := server.CreateDataChannel(label, nil)
		require.NoError(t, err)
		dc.OnOpen(func() {
			raw, err := dc.DetachWithDeadline()
			opened <- detached{dc: dc, raw: raw, err: err}
		})
	}
	vnettest.SignalPair(t, server, client)
	primary := p.TransportManager.getTransport(true)
	for range 2 {
		channel := receive(t, opened)
		require.NoError(t, channel.err)
		writer := datachannel.NewDataChannelWriterReliable(channel.dc, channel.raw, 0)
		primary.lock.Lock()
		previous := primary.reliableDC
		if channel.dc.Label() == ReliableDataChannel {
			primary.reliableDC = writer
		} else {
			previous = primary.dataTrackDC
			primary.dataTrackDC = writer
		}
		primary.lock.Unlock()
		require.Nil(t, previous, "channel fixture requires an unconnected participant transport")
		done := make(chan struct{})
		go func() {
			defer close(done)
			buf := make([]byte, 4096)
			for {
				n, _, err := channel.raw.ReadDataChannel(buf)
				if err != nil {
					return
				}
				handler := PublisherTransportHandler{AnyTransportHandler: AnyTransportHandler{p: p}}
				if channel.dc.Label() == ReliableDataChannel {
					handler.OnDataMessage(livekit.DataPacket_RELIABLE, buf[:n])
				} else {
					handler.OnDataTrackMessage(buf[:n], time.Now().UnixNano())
				}
				channels.handled[channel.dc.Label()] <- struct{}{}
			}
		}()
		t.Cleanup(func() {
			primary.lock.Lock()
			if primary.reliableDC == writer {
				primary.reliableDC = nil
			}
			if primary.dataTrackDC == writer {
				primary.dataTrackDC = nil
			}
			primary.lock.Unlock()
			_ = writer.Close()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Error("data channel reader did not stop")
			}
		})
	}
	for range 2 {
		dc := receive(t, clientChannels)
		if dc.Label() == ReliableDataChannel {
			channels.reliable = dc
		} else {
			channels.track = dc
		}
	}
	return channels
}

func TestVCBridgeDataChannelAndDataTrackStats(t *testing.T) {
	before := vcRTCBytes(t)
	svc, stop := vcRTCService(t)
	publisher := vcRTCParticipant(t, "bridge:data-publisher", "internal", svc)
	subscriber := vcRTCParticipant(t, "bridge:data-subscriber", "external", svc)
	pubChannels := vcRTCConnectChannels(t, publisher)
	subChannels := vcRTCConnectChannels(t, subscriber)

	data, err := proto.Marshal(&livekit.DataPacket{
		Kind:  livekit.DataPacket_RELIABLE,
		Value: &livekit.DataPacket_User{User: &livekit.UserPacket{Payload: []byte("channel payload")}},
	})
	require.NoError(t, err)
	require.NoError(t, pubChannels.reliable.Send(data))
	receive(t, pubChannels.handled[ReliableDataChannel])
	require.NoError(t, subscriber.TransportManager.SendDataMessage(livekit.DataPacket_RELIABLE, data))
	require.Equal(t, data, receive(t, subChannels.received[ReliableDataChannel]))

	publisher.params.EnableDataTracks = true
	publisher.HandlePublishDataTrackRequest(&livekit.PublishDataTrackRequest{PubHandle: 7, Name: "bridge-data"})
	track := publisher.UpDataTrackManager.GetPublishedDataTrack(7)
	require.NotNil(t, track)
	down, err := track.AddSubscriber(subscriber)
	require.NoError(t, err)
	t.Cleanup(down.Close)
	packet := &datatrack.Packet{
		Header:  datatrack.Header{Handle: 7, SequenceNumber: 1, FrameNumber: 1, IsStartOfFrame: true, IsFinalOfFrame: true},
		Payload: []byte("track payload"),
	}
	encoded, err := packet.Marshal()
	require.NoError(t, err)
	require.NoError(t, pubChannels.track.Send(encoded))
	receive(t, pubChannels.handled[DataTrackDataChannel])
	forwarded := receive(t, subChannels.received[DataTrackDataChannel])
	var got datatrack.Packet
	require.NoError(t, got.Unmarshal(forwarded))
	require.Equal(t, down.Handle(), got.Handle)
	require.Equal(t, packet.Payload, got.Payload)

	// The data-track writer must not also charge the DataChannel counter.
	publisher.dataChannelStats.Stop()
	subscriber.dataChannelStats.Stop()
	down.Close()
	track.Close()
	publisher.dataChannelStats.Report()
	subscriber.dataChannelStats.Report()
	down.(*DataDownTrack).params.BytesTrackStats.Report()
	track.(*DataTrack).params.BytesTrackStats.Report()
	stop()
	incoming := uint64(len(data) + len(encoded))
	outgoing := uint64(len(data) + len(forwarded))
	vcRTCRequireBytes(t, before, map[string]uint64{
		"incoming": incoming, "outgoing": outgoing,
		"incoming:internal": incoming, "outgoing:external": outgoing,
	})
}

// Observe completion of actual receiver/DownTrack callbacks before stopping the
// telemetry queue; FlushStats or a timer is not an event-processing barrier.
type vcRTCObservedListener struct {
	vcRTCListener
	reports chan uint64
}

func (l *vcRTCObservedListener) OnTrackStats(key telemetry.StatsKey, stat *livekit.AnalyticsStat) {
	l.vcRTCListener.OnTrackStats(key, stat)
	var n uint64
	for _, stream := range stat.Streams {
		n += stream.PrimaryBytes + stream.PaddingBytes + stream.RetransmitBytes
	}
	if n != 0 {
		l.reports <- n
	}
}

func vcRTCWaitReport(t *testing.T, reports <-chan uint64, want uint64) {
	t.Helper()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	var total uint64
	for total < want {
		select {
		case n := <-reports:
			total += n
		case <-timer.C:
			t.Fatalf("media callbacks reported %d bytes, want %d", total, want)
		}
	}
	require.Equal(t, want, total)
}

func TestVCBridgeMediaCallbacksClassifyReceiverNotPublisher(t *testing.T) {
	before := vcRTCBytes(t)
	svc, stop := vcRTCService(t)
	publisher := vcRTCParticipant(t, "bridge:media-publisher", "internal", svc)
	oldListener := &vcRTCObservedListener{vcRTCListener: vcRTCListener{svc: svc}, reports: make(chan uint64, 16)}
	publisher.setTelemetryListener(oldListener)

	// Enter the real participant media-receipt path, which installs the upstream
	// SFU receiver's stats callback (newSlotInputPublication bypasses that path).
	receiver := addRecvonlyAudioTransceiver(t, publisher).Receiver()
	remote := newUnboundAudioTrack(t, receiver)
	factory := publisher.GetBufferFactory()
	factory.GetOrNew(packetio.RTPBufferPacket, uint32(remote.SSRC()))
	factory.GetOrNew(packetio.RTCPBufferPacket, uint32(remote.SSRC()))
	publisher.AddTrack(&livekit.AddTrackRequest{Cid: remote.ID(), Name: "remote-author", Type: livekit.TrackType_AUDIO, Source: livekit.TrackSource_MICROPHONE})
	track, isNew, added, _ := publisher.mediaTrackReceived(remote, receiver)
	require.NotNil(t, track)
	require.True(t, isNew)
	require.True(t, added)
	t.Cleanup(func() { track.Close(false) })

	publisher.ClearTelemetryListener()
	pubReports := make(chan uint64, 16)
	publisher.setTelemetryListener(&vcRTCObservedListener{vcRTCListener: vcRTCListener{svc: svc}, reports: pubReports})
	var downTracks []*sfu.DownTrack
	var packets []chan rtp.Packet
	var reports []chan uint64
	for i, identity := range []livekit.ParticipantIdentity{"alice", "bob", "bridge:media-subscriber"} {
		network := ""
		if i == 2 {
			network = "local"
		}
		subscriber := vcRTCParticipant(t, identity, network, svc)
		reported := make(chan uint64, 16)
		subscriber.setTelemetryListener(&vcRTCObservedListener{vcRTCListener: vcRTCListener{svc: svc}, reports: reported})
		sub, err := track.AddSubscriber(subscriber)
		require.NoError(t, err)
		dt := sub.DownTrack()
		t.Cleanup(func() { dt.CloseWithFlush(false, true) })
		require.Same(t, dt, sub.RTPSender().Track(), "subscription must retain the real Pion DownTrack")
		captured := make(chan rtp.Packet, 16)
		_, err = dt.Bind(slotCapture{ssrc: webrtc.SSRC(100 + i), out: captured})
		require.NoError(t, err)
		require.Eventually(t, sub.IsBound, time.Second, time.Millisecond)
		dt.SetConnected()
		if i == 2 {
			// Existing subscriptions retain the listener selected for this connection.
			subscriber.setTelemetryListener(&vcRTCListener{svc: svc})
		}
		downTracks = append(downTracks, dt)
		packets = append(packets, captured)
		reports = append(reports, reported)
	}

	buff := factory.GetBuffer(uint32(remote.SSRC()))
	require.NotNil(t, buff)
	for seq := uint16(100); seq < 102; seq++ {
		packet := &rtp.Packet{
			Header:  rtp.Header{Version: 2, SSRC: uint32(remote.SSRC()), PayloadType: uint8(remote.Codec().PayloadType), SequenceNumber: seq, Timestamp: uint32(seq) * 960},
			Payload: []byte{0xf8, 1, 2, byte(seq)},
		}
		raw, err := packet.Marshal()
		require.NoError(t, err)
		_, err = buff.Write(raw)
		require.NoError(t, err)
		for _, captured := range packets {
			require.Equal(t, packet.Payload, receive(t, captured).Payload)
		}
	}
	for i, dt := range downTracks {
		require.Eventually(t, func() bool { return dt.GetTrackStats().GetPackets() == 2 }, time.Second, time.Millisecond)
		dt.CloseWithFlush(false, true)
		vcRTCWaitReport(t, reports[i], 32)
	}
	// MediaTrack.Close only detaches receivers. End the RTP producer itself
	// and keep its buffer available until the final stats callback.
	track.PrimaryReceiver().(*sfu.WebRTCReceiver).Close("end of stream", false)
	vcRTCWaitReport(t, pubReports, 32)
	require.NoError(t, buff.Close())
	select {
	case n := <-oldListener.reports:
		t.Fatalf("replaced publisher listener received %d bytes", n)
	default:
	}
	stop()
	vcRTCRequireBytes(t, before, map[string]uint64{
		"incoming": 32, "outgoing": 96,
		"incoming:internal": 32, "outgoing:local": 32,
	})
}
