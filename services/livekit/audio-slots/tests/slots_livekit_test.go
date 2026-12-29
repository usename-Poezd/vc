package rtc

import (
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	piondc "github.com/pion/datachannel"
	"github.com/pion/interceptor"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/livekit/livekit-server/pkg/config"
	"github.com/livekit/livekit-server/pkg/routing/routingfakes"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/rtc/types/typesfakes"
	"github.com/livekit/livekit-server/pkg/sfu"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/livekit-server/pkg/sfu/datachannel"
	"github.com/livekit/livekit-server/pkg/sfu/sfufakes"
	sfutestutils "github.com/livekit/livekit-server/pkg/sfu/testutils"
	"github.com/livekit/livekit-server/pkg/testutils/vnettest"
	"github.com/livekit/mediatransportutil/pkg/codec"
	"github.com/livekit/mediatransportutil/pkg/rtcconfig"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/codecs/mime"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	"github.com/livekit/protocol/observability/roomobs"
	"github.com/livekit/protocol/utils"
	"github.com/livekit/protocol/utils/guid"
)

func slotParticipant(t *testing.T, id livekit.ParticipantIdentity, canSubscribe bool) *ParticipantImpl {
	t.Helper()
	// Use a real ParticipantImpl on Pion's virtual network, not host ICE
	// interface discovery (which also makes the tests portable in CI).
	hosts := vnettest.NewHosts(t)
	conf := config.DefaultConfig
	settings := vnettest.NewSettingEngine(hosts.OfferNet)
	settings.DisableActiveTCP(true)
	rtcConf := &WebRTCConfig{
		WebRTCConfig: rtcconfig.WebRTCConfig{SettingEngine: settings},
		Receiver:     ReceiverConfig{PacketBufferSizeVideo: 500, PacketBufferSizeAudio: 500},
		Publisher:    getPublisherConfig(false, conf.RTC.FlexFEC),
		Subscriber:   getSubscriberConfig(conf.RTC.CongestionControl.UseSendSideBWEInterceptor || conf.RTC.CongestionControl.UseSendSideBWE, conf.RTC.FlexFEC),
	}
	rtcConf.SetBufferFactory(buffer.NewFactoryOfBufferFactory(500, 200).CreateBufferFactory())
	grants := &auth.ClaimGrants{Video: &auth.VideoGrant{}}
	grants.Video.SetCanSubscribe(canSubscribe)
	codecs := make([]*livekit.Codec, 0, len(conf.Room.EnabledCodecs))
	for _, c := range conf.Room.EnabledCodecs {
		codecs = append(codecs, &livekit.Codec{Mime: c.Mime, FmtpLine: c.FmtpLine})
	}
	sid := livekit.ParticipantID(guid.New(utils.ParticipantPrefix))
	p, err := NewParticipant(ParticipantParams{
		SID: sid, Identity: id, Config: rtcConf, Sink: &routingfakes.FakeMessageSink{},
		ProtocolVersion: types.CurrentProtocol, SessionStartTime: time.Now(), PLIThrottleConfig: conf.RTC.PLIThrottle,
		Grants: grants, PublishEnabledCodecs: codecs, SubscribeEnabledCodecs: codecs,
		ClientInfo: ClientInfo{ClientInfo: &livekit.ClientInfo{Sdk: livekit.ClientInfo_JS, Version: "2.15.2"}},
		Logger:     LoggerWithParticipant(logger.GetLogger(), id, sid, false),
		Reporter:   roomobs.NewNoopParticipantSessionReporter(), TelemetryListener: &typesfakes.FakeParticipantTelemetryListener{},
		VersionGenerator: utils.NewDefaultTimedVersionGenerator(), ParticipantListener: &typesfakes.FakeLocalParticipantListener{},
		ParticipantHelper: &typesfakes.FakeLocalParticipantHelper{},
	})
	require.NoError(t, err)
	p.updateState(livekit.ParticipantInfo_ACTIVE)

	t.Cleanup(func() {
		_ = p.Close(true, types.ParticipantCloseReasonClientRequestLeave, false)
		<-p.CloseDone()
	})
	// The upstream constructor notifies ACTIVE asynchronously. Finish that
	// notification before a test replaces its listener with a real room.
	listener := p.params.ParticipantListener.(*typesfakes.FakeLocalParticipantListener)
	require.Eventually(t, func() bool { return listener.OnStateChangeCallCount() != 0 }, time.Second, time.Millisecond)
	return p
}

// slotMaps читает protobuf/JSON из reliable-канала Pion в виртуальной сети.
// ACTIVE, готовность reliable и слушатель участника остаются без изменений.
func slotMaps(t *testing.T, p *ParticipantImpl) <-chan [slotCount]string {
	t.Helper()
	hosts := vnettest.NewHosts(t)
	client := vnettest.NewPeerConnection(t, vnettest.PCConfig{Net: hosts.AnswerNet})
	settings := vnettest.NewSettingEngine(hosts.OfferNet)
	settings.DetachDataChannels()
	server, err := webrtc.NewAPI(webrtc.WithSettingEngine(settings)).NewPeerConnection(webrtc.Configuration{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Close() })

	maps := make(chan [slotCount]string, 64)
	client.OnDataChannel(func(dc *webrtc.DataChannel) {
		dc.OnMessage(func(msg webrtc.DataChannelMessage) {
			var packet livekit.DataPacket
			if err := proto.Unmarshal(msg.Data, &packet); err != nil {
				t.Errorf("decoding reliable data packet: %v", err)
				return
			}
			user := packet.GetUser()
			if user.GetTopic() == "audio.slots.test.barrier" {
				maps <- [slotCount]string{"test:barrier"}
				return
			}
			if user.GetTopic() != "audio.slots" {
				return
			}
			if packet.Kind != livekit.DataPacket_RELIABLE || packet.ParticipantIdentity != "audio:slots" ||
				packet.ParticipantSid == "" || user.ParticipantIdentity != packet.ParticipantIdentity || user.ParticipantSid != packet.ParticipantSid {
				t.Errorf("invalid audio.slots envelope: %v", &packet)
				return
			}
			var body struct {
				Sources []string `json:"sources"`
			}
			if err := json.Unmarshal(user.Payload, &body); err != nil {
				t.Errorf("decoding audio.slots map: %v", err)
				return
			}
			if len(body.Sources) != slotCount {
				t.Errorf("audio.slots map has %d sources, want %d", len(body.Sources), slotCount)
				return
			}
			var sources [slotCount]string
			copy(sources[:], body.Sources)
			maps <- sources
		})
	})

	type openedChannel struct {
		raw piondc.ReadWriteCloserDeadliner
		err error
	}
	opened := make(chan openedChannel, 1)
	dc, err := server.CreateDataChannel(ReliableDataChannel, nil)
	require.NoError(t, err)
	dc.OnOpen(func() {
		raw, err := dc.DetachWithDeadline()
		opened <- openedChannel{raw: raw, err: err}
	})
	vnettest.SignalPair(t, server, client)
	channel := receive(t, opened)
	require.NoError(t, channel.err)
	writer := datachannel.NewDataChannelWriterReliable(dc, channel.raw, 0)
	primary := p.TransportManager.getTransport(true)
	primary.lock.Lock()
	previous := primary.reliableDC
	primary.reliableDC = writer
	primary.lock.Unlock()
	require.Nil(t, previous, "slotMaps requires an unconnected participant transport")
	t.Cleanup(func() {
		primary.lock.Lock()
		if primary.reliableDC == writer {
			primary.reliableDC = nil
		}
		primary.lock.Unlock()
		_ = writer.Close()
	})
	return maps
}

// Барьер в том же ordered-канале учитывает и карты в буферах SCTP.
func slotMapEmpty(t *testing.T, p *ParticipantImpl, maps <-chan [slotCount]string) {
	t.Helper()
	topic := "audio.slots.test.barrier"
	raw, err := proto.Marshal(&livekit.DataPacket{
		Kind:  livekit.DataPacket_RELIABLE,
		Value: &livekit.DataPacket_User{User: &livekit.UserPacket{Topic: &topic}},
	})
	require.NoError(t, err)
	require.NoError(t, p.TransportManager.SendDataMessage(livekit.DataPacket_RELIABLE, raw))
	require.Equal(t, [slotCount]string{"test:barrier"}, receive(t, maps), "unexpected pending slot map")
}

func slotRoom(t *testing.T, authors ...string) (*Room, *room) {
	t.Helper()
	rm := newRoomWithParticipants(t, testRoomOpts{})
	r := testRoom(t, authors...)
	rm.slots = r
	return rm, r
}

func joinSlotParticipant(t *testing.T, rm *Room, p *ParticipantImpl) {
	t.Helper()
	p.setListener(rm.LocalParticipantListener())
	require.NoError(t, rm.Join(p, nil, &ParticipantOptions{AutoSubscribe: false}, nil))
}

func TestAudioSlotJoin(t *testing.T) {
	cases := []struct {
		name         string
		identity     livekit.ParticipantIdentity
		canSubscribe bool
		recorder     bool
		service      bool
		slots        bool
	}{
		{name: "subscriber", identity: "alice", canSubscribe: true, slots: true},
		{name: "no subscription permission", identity: "alice"},
		{name: "one byte identity", identity: "a", canSubscribe: true, slots: true},
		{name: "allowed alphabet", identity: "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-", canSubscribe: true, slots: true},
		{name: "128 byte identity", identity: livekit.ParticipantIdentity(strings.Repeat("a", 128)), canSubscribe: true, slots: true},
		{name: "129 byte identity", identity: livekit.ParticipantIdentity(strings.Repeat("a", 129)), canSubscribe: true},
		{name: "invalid identity character", identity: "alice.name", canSubscribe: true},
		{name: "non ASCII identity", identity: "алиса", canSubscribe: true},
		{name: "bridge", identity: "bridge:mr-2", canSubscribe: true, service: true},
		{name: "one byte bridge suffix", identity: "bridge:a", canSubscribe: true, service: true},
		{name: "128 byte bridge suffix", identity: livekit.ParticipantIdentity("bridge:" + strings.Repeat("a", 128)), canSubscribe: true, service: true},
		{name: "empty bridge suffix", identity: "bridge:", canSubscribe: true},
		{name: "colon in bridge suffix", identity: "bridge:a:b", canSubscribe: true},
		{name: "129 byte bridge suffix", identity: livekit.ParticipantIdentity("bridge:" + strings.Repeat("a", 129)), canSubscribe: true},
		{name: "non ASCII bridge suffix", identity: "bridge:мост", canSubscribe: true},
		{name: "recorder identity without grant", identity: "recorder:x", canSubscribe: true},
		{name: "recorder grant without prefix", identity: "recorder", canSubscribe: true, recorder: true, service: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := testRoom(t)
			p := slotParticipant(t, tc.identity, tc.canSubscribe)
			if tc.recorder {
				grants := *p.ClaimGrants()
				video := *grants.Video
				video.Recorder = true
				grants.Video = &video
				p.grants.Store(&grants)
			}
			require.Equal(t, tc.service, serviceParticipant(p))
			response := &livekit.JoinResponse{}
			require.NoError(t, r.join(p, response))
			if !tc.slots {
				require.Empty(t, response.OtherParticipants)
				require.NotContains(t, r.outputs, p)
				require.False(t, r.subscriber(p))
				require.Empty(t, p.TransportManager.subscriber.pc.GetSenders())
				return
			}

			require.True(t, r.subscriber(p))
			require.False(t, (*room)(nil).subscriber(p))
			require.Len(t, response.OtherParticipants, 1)
			publisher := response.OtherParticipants[0]
			require.Same(t, r.publisher, publisher)
			require.Equal(t, "audio:slots", publisher.Identity)
			require.NotEmpty(t, publisher.Sid)
			require.Len(t, publisher.Tracks, slotCount)
			seen := make(map[string]struct{}, slotCount)
			for i, track := range publisher.Tracks {
				require.NotEmpty(t, track.Sid)
				require.NotContains(t, seen, track.Sid)
				seen[track.Sid] = struct{}{}
				require.Equal(t, "slot:"+strconv.Itoa(i), track.Name)
				require.Equal(t, webrtc.MimeTypeOpus, track.MimeType)
				require.Equal(t, livekit.TrackType_AUDIO, track.Type)
				require.Equal(t, livekit.TrackSource_MICROPHONE, track.Source)
				require.Equal(t, track.Sid, r.outputs[p][i].ID())
			}
			require.Len(t, p.TransportManager.subscriber.pc.GetSenders(), slotCount)
		})
	}
}

// Capture after Pion has assigned the negotiated SSRC and payload type.
type slotCapture struct {
	ssrc webrtc.SSRC
	out  chan<- rtp.Packet
}

func (c slotCapture) ID() string                                           { return strconv.Itoa(int(c.ssrc)) }
func (c slotCapture) SSRC() webrtc.SSRC                                    { return c.ssrc }
func (slotCapture) SSRCRetransmission() webrtc.SSRC                        { return 0 }
func (slotCapture) SSRCForwardErrorCorrection() webrtc.SSRC                { return 0 }
func (slotCapture) HeaderExtensions() []webrtc.RTPHeaderExtensionParameter { return nil }
func (slotCapture) RTCPReader() interceptor.RTCPReader                     { return nil }
func (c slotCapture) WriteStream() webrtc.TrackLocalWriter                 { return c }
func (slotCapture) CodecParameters() []webrtc.RTPCodecParameters {
	return []webrtc.RTPCodecParameters{{
		RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2},
		PayloadType:        109,
	}}
}

func (c slotCapture) WriteRTP(h *rtp.Header, payload []byte) (int, error) {
	pkt := rtp.Packet{Header: *h, Payload: payload}
	c.out <- *pkt.Clone()
	return pkt.MarshalSize(), nil
}

func (c slotCapture) Write(data []byte) (int, error) {
	var pkt rtp.Packet
	if err := pkt.Unmarshal(data); err != nil {
		return 0, err
	}
	return c.WriteRTP(&pkt.Header, pkt.Payload)
}

type slotVideoCapture struct {
	slotCapture
}

func (slotVideoCapture) CodecParameters() []webrtc.RTPCodecParameters {
	return []webrtc.RTPCodecParameters{{
		RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000},
		PayloadType:        96,
	}}
}

func TestAudioSlotJoinWithoutAutoSubscribe(t *testing.T) {
	rm, r := slotRoom(t, "alice")
	p := slotParticipant(t, "bob", true)
	joined := false
	p.params.Sink.(*routingfakes.FakeMessageSink).WriteMessageCalls(func(msg proto.Message) error {
		if response, ok := msg.(*livekit.SignalResponse); ok && response.GetJoin() != nil {
			joined = true
			complete := true
			for _, out := range r.outputs[p] {
				complete = complete && out != nil
			}
			require.True(t, complete, "physical outputs must precede SendJoinResponse")
			require.Contains(t, response.GetJoin().OtherParticipants, r.publisher)
		}
		return nil
	})
	joinSlotParticipant(t, rm, p)
	require.True(t, joined)
	require.False(t, rm.autoSubscribe(p))
	require.True(t, r.subscriber(p))
	require.Empty(t, p.GetSubscribedTracks())

	packets := make(chan rtp.Packet, 4)
	bindSlot(t, r.outputs[p][0], 100, packets)
	in := testInput(r, "alice")
	pushSynthetic(r, in, testPacket(1, 1, 'a'), 0)
	waitRoutes(t, r, in)
	pushSynthetic(r, in, testPacket(1, 2, 'a'), 0)
	packet := receive(t, packets)
	require.Equal(t, uint32(100), packet.SSRC)
	require.Equal(t, uint8(109), packet.PayloadType)
	require.Equal(t, byte('a'), packet.Payload[3])
}

func TestAudioSlotMapReadiness(t *testing.T) {
	for _, reliableFirst := range []bool{false, true} {
		name := "ACTIVE before reliable"
		if reliableFirst {
			name = "reliable before ACTIVE"
		}
		t.Run(name, func(t *testing.T) {
			rm, r := slotRoom(t, "alice", "carol")
			p := slotParticipant(t, "bob", true)
			maps := slotMaps(t, p)
			p.state.Store(livekit.ParticipantInfo_JOINED)
			joinSlotParticipant(t, rm, p)
			alice, carol := testInput(r, "alice"), testInput(r, "carol")
			pushSynthetic(r, alice, testPacket(1, 1, 'a'), 0)
			waitRoutes(t, r, alice)
			r.sendMap(p)
			slotMapEmpty(t, p, maps)
			if reliableFirst {
				p.onPrimaryTransportFullyEstablished()
			} else {
				p.state.Store(livekit.ParticipantInfo_ACTIVE)
				rm.onStateChange(p)
			}
			slotMapEmpty(t, p, maps)
			p.reliableDataInfo.joiningMessageLock.Lock()
			queued := len(p.reliableDataInfo.joiningUnsequencedMessages)
			p.reliableDataInfo.joiningMessageLock.Unlock()
			require.Zero(t, queued, "slot maps must not enter the joining replay queue")

			// После второго события готовности отправляется только актуальная карта.
			r.send(roomEvent{kind: evRemoveInput, input: alice})
			pushSynthetic(r, carol, testPacket(2, 1, 'c'), 0)
			waitRoutes(t, r, carol)
			slotMapEmpty(t, p, maps)
			routes := r.routing.Load()
			if reliableFirst {
				p.state.Store(livekit.ParticipantInfo_ACTIVE)
				rm.onStateChange(p)
			} else {
				p.onPrimaryTransportFullyEstablished()
			}
			require.Equal(t, [slotCount]string{"carol"}, receive(t, maps))
			slotMapEmpty(t, p, maps)
			require.Same(t, routes, r.routing.Load(), "readiness must not rebuild RTP routing")
		})
	}
}

func TestAudioSlotResumePreservesSIDAndOutputs(t *testing.T) {
	rm, r := slotRoom(t, "alice")
	p := slotParticipant(t, "bob", true)
	maps := slotMaps(t, p)
	p.setListener(rm.LocalParticipantListener())
	require.NoError(t, rm.Join(p, &routingfakes.FakeMessageSource{}, &ParticipantOptions{AutoSubscribe: false}, nil))
	p.onPrimaryTransportFullyEstablished()
	require.Equal(t, [slotCount]string{}, receive(t, maps))
	alice := testInput(r, "alice")
	pushSynthetic(r, alice, testPacket(1, 1, 'a'), 0)
	waitRoutes(t, r, alice)
	require.Equal(t, [slotCount]string{"alice"}, receive(t, maps))
	before, routes := r.outputs[p], r.routing.Load()
	publisher := proto.CloneOf(r.publisher)
	senders := p.TransportManager.subscriber.pc.GetSenders()
	packets := make(chan rtp.Packet, 4)
	bindSlot(t, before[0], 100, packets)
	pushSynthetic(r, alice, testPacket(1, 2, 'a'), 0)
	first := receive(t, packets)

	sink := &routingfakes.FakeMessageSink{}
	require.NoError(t, rm.ResumeParticipant(p, &routingfakes.FakeMessageSource{}, sink,
		func() (*livekit.ICEConfig, []*livekit.ICEServer) { return &livekit.ICEConfig{}, nil },
		livekit.ReconnectReason_RR_SIGNAL_DISCONNECTED, 0))
	require.Equal(t, [slotCount]string{"alice"}, receive(t, maps))
	slotMapEmpty(t, p, maps)
	require.True(t, proto.Equal(publisher, r.publisher))
	require.Same(t, routes, r.routing.Load())
	for i, out := range before {
		require.Same(t, out, r.outputs[p][i])
		require.Same(t, senders[i], p.TransportManager.subscriber.pc.GetSenders()[i])
	}
	foundPublisher := false
	for i := range sink.WriteMessageCallCount() {
		response := sink.WriteMessageArgsForCall(i).(*livekit.SignalResponse)
		for _, info := range response.GetUpdate().GetParticipants() {
			if info.Identity == "audio:slots" {
				foundPublisher = true
				require.True(t, proto.Equal(publisher, info))
			}
		}
	}
	require.True(t, foundPublisher, "resume must advertise the same virtual publisher and track SIDs")
	pushSynthetic(r, alice, testPacket(1, 3, 'b'), 0)
	second := receive(t, packets)
	require.Equal(t, first.SSRC, second.SSRC)
	require.Equal(t, first.SequenceNumber+1, second.SequenceNumber)
	require.Equal(t, first.Timestamp+960, second.Timestamp)
}

func TestAudioSlotSharedPublisherAndIndependentBindings(t *testing.T) {
	r := testRoom(t, "alice", "bob")
	alice, bob := slotParticipant(t, "alice", true), slotParticipant(t, "bob", true)
	aliceResponse, bobResponse := &livekit.JoinResponse{}, &livekit.JoinResponse{}
	require.NoError(t, r.join(alice, aliceResponse))
	require.NoError(t, r.join(bob, bobResponse))
	require.Same(t, r.publisher, aliceResponse.OtherParticipants[0])
	require.Same(t, r.publisher, bobResponse.OtherParticipants[0])
	another := testRoom(t)
	require.NotEqual(t, r.publisher.Sid, another.publisher.Sid)
	otherIDs := make(map[string]struct{}, slotCount)
	for _, track := range another.publisher.Tracks {
		otherIDs[track.Sid] = struct{}{}
	}
	aliceOut, bobOut := make(chan rtp.Packet, 16), make(chan rtp.Packet, 16)
	for i, track := range r.publisher.Tracks {
		require.NotContains(t, otherIDs, track.Sid)
		a, b := r.outputs[alice][i], r.outputs[bob][i]
		require.NotSame(t, a, b)
		require.NotSame(t, a.TrackLocalStaticRTP, b.TrackLocalStaticRTP)
		require.Equal(t, track.Sid, a.ID())
		require.Equal(t, track.Sid, b.ID())
		stream := PackStreamID(livekit.ParticipantID(r.publisher.Sid), livekit.TrackID(track.Sid))
		require.Equal(t, stream, a.StreamID())
		require.Equal(t, stream, b.StreamID())
		bindSlot(t, a, webrtc.SSRC(100+i), aliceOut)
		bindSlot(t, b, webrtc.SSRC(200+i), bobOut)
	}
	a, b := testInput(r, "alice"), testInput(r, "bob")
	pushSynthetic(r, a, testPacket(1, 1, 'a'), 0)
	pushSynthetic(r, b, testPacket(2, 1, 'b'), 0)
	waitRoutes(t, r, a, b)
	pushSynthetic(r, a, testPacket(1, 2, 'a'), 0)
	bobFirst := receive(t, bobOut)
	require.Equal(t, uint32(200), bobFirst.SSRC)
	require.Equal(t, []byte{0xf8, 1, 2, 'a'}, bobFirst.Payload)
	empty(t, aliceOut)
	pushSynthetic(r, b, testPacket(2, 2, 'b'), 0)
	aliceFirst := receive(t, aliceOut)
	require.Equal(t, uint32(101), aliceFirst.SSRC)
	require.Equal(t, []byte{0xf8, 1, 2, 'b'}, aliceFirst.Payload)
	require.Equal(t, bobFirst.SequenceNumber, aliceFirst.SequenceNumber)
	require.Equal(t, uint8(109), aliceFirst.PayloadType)
	empty(t, bobOut)
	pushSynthetic(r, a, testPacket(1, 3, 'c'), 0)
	bobSecond := receive(t, bobOut)
	require.Equal(t, bobFirst.SequenceNumber+1, bobSecond.SequenceNumber)
	require.Equal(t, bobFirst.Timestamp+960, bobSecond.Timestamp)
	empty(t, aliceOut)
	empty(t, bobOut)
}

func TestAudioSlotLeaveRejoin(t *testing.T) {
	for _, closeParticipant := range []bool{false, true} {
		name := "leave"
		if closeParticipant {
			name = "participant close"
		}
		t.Run(name, func(t *testing.T) {
			r := testRoom(t, "alice")
			old := slotParticipant(t, "bob", true)
			require.NoError(t, r.join(old, &livekit.JoinResponse{}))
			oldTracks := r.outputs[old]
			oldPackets := make(chan rtp.Packet, 8)
			bindSlot(t, oldTracks[0], 100, oldPackets)
			in := testInput(r, "alice")
			pushSynthetic(r, in, testPacket(1, 1, 'a'), 0)
			waitRoutes(t, r, in)
			pushSynthetic(r, in, testPacket(1, 2, 'a'), 0)
			require.Equal(t, uint32(100), receive(t, oldPackets).SSRC)
			if closeParticipant {
				require.NoError(t, old.Close(true, types.ParticipantCloseReasonClientRequestLeave, false))
				<-old.CloseDone()
			} else {
				r.send(roomEvent{kind: evLeave, participant: old})
			}
			require.False(t, r.subscriber(old))
			require.NotContains(t, r.outputs, old)
			pushSynthetic(r, in, testPacket(1, 3, 'b'), 0)
			empty(t, oldPackets)

			current := slotParticipant(t, "bob", true)
			response := &livekit.JoinResponse{}
			require.NoError(t, r.join(current, response))
			require.Same(t, r.publisher, response.OtherParticipants[0])
			for i, out := range r.outputs[current] {
				require.NotSame(t, oldTracks[i], out)
				require.Equal(t, oldTracks[i].ID(), out.ID())
			}
			packets := make(chan rtp.Packet, 4)
			bindSlot(t, r.outputs[current][0], 200, packets)
			r.send(roomEvent{kind: evLeave, participant: old})
			r.sendMap(old)
			require.True(t, r.subscriber(current))
			pushSynthetic(r, in, testPacket(1, 4, 'c'), 0)
			require.Equal(t, uint32(200), receive(t, packets).SSRC)
			empty(t, oldPackets)
		})
	}
}

// Ждём настройки StreamAllocator и расширений RTP, а не только IsBound.
type slotVideoBinding struct {
	types.SubscribedTrack
	ready chan<- *sfu.DownTrack
}

func (b slotVideoBinding) AddOnBind(onBind func(error)) {
	b.SubscribedTrack.AddOnBind(func(err error) {
		onBind(err)
		b.ready <- b.DownTrack()
	})
}

func TestAudioSlotSubscriptionsAndSettingsKeepVideo(t *testing.T) {
	rm, r := slotRoom(t, "alice", "carol")
	pub, p := slotParticipant(t, "publisher", false), slotParticipant(t, "bob", true)
	joinSlotParticipant(t, rm, pub)
	joinSlotParticipant(t, rm, p)
	p.params.ParticipantHelper.(*typesfakes.FakeLocalParticipantHelper).ResolveMediaTrackCalls(rm.ResolveMediaTrackForSubscriber)
	videoReady := make(chan *sfu.DownTrack, 1)
	onSubscribed := p.SubscriptionManager.params.OnTrackSubscribed
	p.SubscriptionManager.params.OnTrackSubscribed = func(track types.SubscribedTrack) {
		onSubscribed(slotVideoBinding{track, videoReady})
	}
	video := NewMediaTrack(MediaTrackParams{
		ParticipantID: pub.ID, ParticipantIdentity: pub.Identity(), Logger: pub.GetLogger(),
		TelemetryListener: pub.GetTelemetryListener, ReceiverConfig: ReceiverConfig{PacketBufferSizeVideo: 512},
	}, &livekit.TrackInfo{Sid: "TR_video", Name: "camera", Type: livekit.TrackType_VIDEO, Source: livekit.TrackSource_CAMERA, MimeType: webrtc.MimeTypeVP8})
	t.Cleanup(func() { video.Close(false) })
	receiver := &sfufakes.FakeTrackReceiver{}
	receiver.TrackIDReturns(video.ID())
	receiver.StreamIDReturns("camera")
	receiver.CodecReturns(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000},
		PayloadType:        96,
	})
	receiver.MimeReturns(mime.MimeTypeVP8)
	receiver.VideoLayerModeReturns(livekit.VideoLayer_ONE_SPATIAL_LAYER_PER_STREAM)
	receiver.TrackInfoReturns(video.ToProto())
	receiver.CodecStateReturns(sfu.ReceiverCodecStateNormal)
	receiver.ReadRTPReturns(0, io.EOF)
	receiver.AddOnReadyCalls(func(f func()) { f() })
	var bitrates sfu.Bitrates
	bitrates[0][0] = 100_000
	receiver.GetLayeredBitrateReturns([]int32{0}, bitrates)
	video.SetupReceiver(receiver, 0, "video")
	rm.onTrackPublished(pub, video)
	require.Empty(t, p.GetSubscribedTracks(), "autoSubscribe=false must still apply to normal video")

	packets := make(chan rtp.Packet, 16)
	outputs := r.outputs[p]
	for i, out := range outputs[:2] {
		bindSlot(t, out, webrtc.SSRC(100+i), packets)
	}
	alice, carol := testInput(r, "alice"), testInput(r, "carol")
	pushSynthetic(r, alice, testPacket(1, 1, 'a'), 0)
	pushSynthetic(r, carol, testPacket(2, 1, 'c'), 0)
	waitRoutes(t, r, alice, carol)
	sequence := uint64(1)
	checkAudio := func() {
		t.Helper()
		sequence++
		pushSynthetic(r, alice, testPacket(1, sequence, 'a'), 0)
		pushSynthetic(r, carol, testPacket(2, sequence, 'c'), 0)
		for i, tag := range []byte{'a', 'c'} {
			pkt := receive(t, packets)
			require.Equal(t, uint32(100+i), pkt.SSRC)
			require.Equal(t, tag, pkt.Payload[3])
		}
		empty(t, packets)
		p.SubscriptionManager.lock.RLock()
		defer p.SubscriptionManager.lock.RUnlock()
		for _, track := range r.publisher.Tracks {
			require.NotContains(t, p.SubscriptionManager.subscriptions, livekit.TrackID(track.Sid), "virtual SIDs must not enter ordinary subscriptions or settings")
		}
	}
	var videoPackets chan rtp.Packet
	waitVideo := func(muted bool) types.SubscribedTrack {
		t.Helper()
		var track types.SubscribedTrack
		require.Eventually(t, func() bool {
			tracks := p.GetSubscribedTracks()
			if len(tracks) != 1 || tracks[0].ID() != video.ID() || tracks[0].IsMuted() != muted {
				return false
			}
			track = tracks[0]
			return true
		}, 2*time.Second, time.Millisecond)
		require.Same(t, video, track.MediaTrack())
		dt := track.DownTrack()
		require.Equal(t, webrtc.RTPCodecTypeVideo, dt.Kind())
		require.Same(t, dt, track.RTPSender().Track(), "normal video must use a real Pion sender and DownTrack")
		if !track.IsBound() {
			videoPackets = make(chan rtp.Packet, 64)
			ctx := slotVideoCapture{slotCapture{ssrc: 500, out: videoPackets}}
			negotiated, err := dt.Bind(ctx)
			require.NoError(t, err)
			require.Equal(t, webrtc.MimeTypeVP8, negotiated.MimeType)
			t.Cleanup(func() { require.NoError(t, dt.Unbind(ctx)) })
			require.Same(t, dt, receive(t, videoReady))
			require.True(t, track.IsBound())
		}
		dt.SetConnected()
		if !muted {
			dt.UpTrackMaxPublishedLayerChange(0)
			dt.SetMaxSpatialLayer(0)
			dt.AllocateOptimal(false, false)
		}
		return track
	}
	videoSequence := uint16(100)
	checkVideo := func(track types.SubscribedTrack) {
		t.Helper()
		videoSequence++
		packet, err := sfutestutils.GetTestExtPacketVP8(&sfutestutils.TestExtPacketParams{
			SequenceNumber: videoSequence, Timestamp: uint32(videoSequence) * 3000,
			SSRC: 900, PayloadType: 96, PayloadSize: 50, Marker: true, ArrivalTime: time.Now(),
		}, &codec.VP8{FirstByte: 0x10, S: true, HeaderSize: 1, PictureID: videoSequence, IsKeyFrame: true})
		require.NoError(t, err)
		packet.Packet.Payload[0] = 0x10
		packet.Packet.Payload[49] = 'v'
		require.Equal(t, int32(1), track.DownTrack().WriteRTP(packet, 0))
		got := receive(t, videoPackets)
		require.Equal(t, uint32(500), got.SSRC)
		require.Equal(t, uint8(96), got.PayloadType)
		require.Equal(t, byte('v'), got.Payload[len(got.Payload)-1])
	}
	slot0, slot1 := r.publisher.Tracks[0].Sid, r.publisher.Tracks[1].Sid
	subscription := func(subscribe bool) *livekit.UpdateSubscription {
		return &livekit.UpdateSubscription{
			Subscribe: subscribe, TrackSids: []string{slot0, string(video.ID())},
			ParticipantTracks: []*livekit.ParticipantTracks{
				{ParticipantSid: r.publisher.Sid, TrackSids: []string{slot1}},
				{ParticipantSid: string(pub.ID()), TrackSids: []string{slot0, string(video.ID())}},
			},
		}
	}
	signalSubscription := func(subscribe bool) {
		t.Helper()
		require.NoError(t, p.HandleSignalMessage(&livekit.SignalRequest{Message: &livekit.SignalRequest_Subscription{Subscription: subscription(subscribe)}}))
	}
	signalSettings := func(disabled bool) {
		t.Helper()
		require.NoError(t, p.HandleSignalMessage(&livekit.SignalRequest{Message: &livekit.SignalRequest_TrackSetting{
			TrackSetting: &livekit.UpdateTrackSettings{TrackSids: []string{slot0, string(video.ID()), slot1}, Disabled: disabled},
		}}))
	}
	checkAudio()
	signalSubscription(true)
	checkVideo(waitVideo(false))
	checkAudio()
	signalSettings(true)
	waitVideo(true)
	checkAudio()
	signalSettings(false)
	checkVideo(waitVideo(false))
	checkAudio()
	signalSubscription(false)
	require.Eventually(t, func() bool { return len(p.GetSubscribedTracks()) == 0 }, 2*time.Second, time.Millisecond)
	checkAudio()
	require.NoError(t, rm.onSyncState(p, &livekit.SyncState{
		Subscription: subscription(true), TrackSidsDisabled: []string{slot0, string(video.ID()), slot1},
	}))
	waitVideo(true)
	checkAudio()
	require.NoError(t, rm.onSyncState(p, &livekit.SyncState{Subscription: subscription(false)}))
	require.Eventually(t, func() bool { return len(p.GetSubscribedTracks()) == 0 }, 2*time.Second, time.Millisecond)
	checkAudio()
	signalSubscription(true)
	signalSettings(false)
	checkVideo(waitVideo(false))
	checkAudio()
}

// No two-second heartbeat: an unchanged Top sends no maps, even while RTP
// continues. An explicit resume/ready event may resend the current snapshot.
func TestAudioSlotMapNoHeartbeat(t *testing.T) {
	r := testRoom(t, "alice")
	p := slotParticipant(t, "bob", true)
	maps := slotMaps(t, p)
	p.onPrimaryTransportFullyEstablished()
	require.NoError(t, r.join(p, &livekit.JoinResponse{}))
	require.Equal(t, [slotCount]string{}, receive(t, maps))
	in := testInput(r, "alice")
	pushSynthetic(r, in, testPacket(1, 1, 'a'), 0)
	require.Equal(t, [slotCount]string{"alice"}, receive(t, maps))
	ticker := time.NewTicker(routeInterval)
	defer ticker.Stop()
	deadline := time.NewTimer(2200 * time.Millisecond)
	defer deadline.Stop()
	seq := uint64(2)
	for {
		select {
		case <-ticker.C:
			pushSynthetic(r, in, testPacket(1, seq, 'a'), 0)
			seq++
		case <-deadline.C:
			slotMapEmpty(t, p, maps)
			r.sendMap(p)
			require.Equal(t, [slotCount]string{"alice"}, receive(t, maps))
			return
		}
	}
}
