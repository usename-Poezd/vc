package rtc

import (
	"sync"
	"testing"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/routing/routingfakes"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/protocol/livekit"
)

func TestVCBridgeSlotClose(t *testing.T) {
	before := vcRTCBytes(t)
	svc, stop := vcRTCService(t)
	p := vcRTCParticipant(t, "listener", "", svc)
	out, err := addSlotOutput(p, "TR_slot", "audio:slots")
	require.NoError(t, err)
	at := time.Now().Add(-time.Second).UnixNano()
	out.forward(outputPacket(1, 10, 960, at, false, 'a'), 960)
	wire := make(chan rtp.Packet, 4)
	_, err = out.Bind(slotFailCapture{slotCapture{ssrc: 100, out: wire}})
	require.NoError(t, err)
	out.forward(outputPacket(1, 11, 1920, at+20e6, false, 'x'), 960)
	out.forward(outputPacket(1, 12, 2880, at+40e6, false, 'b'), 960)
	require.Equal(t, byte('b'), receive(t, wire).Payload[3])
	reports, _ := p.TransportManager.slotReports()
	require.Len(t, reports, 1)
	require.EqualValues(t, 32, reports[0].(*rtcp.SenderReport).OctetCount)
	// No receiver report or periodic tick. The existing sender count includes
	// the successful pre-Bind write; only the second success reached Pion.
	require.NoError(t, p.Close(false, types.ParticipantCloseReasonClientRequestLeave, false))
	out.forward(outputPacket(1, 13, 3840, at+60e6, false, 'c'), 960)
	empty(t, wire)
	stop()
	vcRTCRequireBytes(t, before, map[string]uint64{"outgoing": 32})
}

func TestVCBridgeSlotLateFillResumeAndConcurrentClose(t *testing.T) {
	before := vcRTCBytes(t)
	svc, stop := vcRTCService(t)
	rm, r := slotRoom(t)
	p := vcRTCParticipant(t, "listener", "", svc)
	observed := &vcRTCObservedListener{vcRTCListener: vcRTCListener{svc: svc}, reports: make(chan uint64, 16)}
	p.setTelemetryListener(observed)
	p.setListener(rm.LocalParticipantListener())
	require.NoError(t, rm.Join(p, &routingfakes.FakeMessageSource{}, &ParticipantOptions{}, nil))
	out := r.outputs[p][0]
	wire := make(chan rtp.Packet, 8)
	bindSlot(t, out, 100, wire)
	out.Report()
	empty(t, observed.reports)
	at := time.Now().Add(-time.Second).UnixNano()
	out.forward(outputPacket(1, 10, 960, at, false, 'a'), 960)
	out.forward(outputPacket(1, 12, 2880, at+40e6, false, 'c'), 960)
	out.Report()
	require.EqualValues(t, 32, receive(t, observed.reports))
	out.forward(outputPacket(1, 11, 1920, at+45e6, true, 'b'), 960)
	out.Report()
	require.EqualValues(t, 16, receive(t, observed.reports), "late fill without advancing the highest SN")
	out.Report()
	empty(t, observed.reports)
	require.NoError(t, rm.ResumeParticipant(p, &routingfakes.FakeMessageSource{}, &routingfakes.FakeMessageSink{},
		func() (*livekit.ICEConfig, []*livekit.ICEServer) { return &livekit.ICEConfig{}, nil }, livekit.ReconnectReason_RR_SIGNAL_DISCONNECTED, 0))
	require.Same(t, out, r.outputs[p][0])
	out.Report()
	empty(t, observed.reports)
	out.forward(outputPacket(2, 1, 1, at+80e6, false, 'd'), 960)
	var readers sync.WaitGroup
	start := make(chan struct{})
	for range 8 {
		readers.Go(func() { <-start; out.Report() })
	}
	close(start)
	require.NoError(t, p.Close(false, types.ParticipantCloseReasonClientRequestLeave, false))
	readers.Wait()
	require.EqualValues(t, 16, receive(t, observed.reports))
	out.Report()
	empty(t, observed.reports)
	stop()
	vcRTCRequireBytes(t, before, map[string]uint64{"outgoing": 64})
}

func TestVCBridgeRepublishedAudioSlot(t *testing.T) {
	before := vcRTCBytes(t)
	svc, stop := vcRTCService(t)
	r := testRoom(t)
	listener := vcRTCParticipant(t, "bob", "", svc)
	require.NoError(t, r.join(listener, &livekit.JoinResponse{}))
	out := r.outputs[listener][0]
	wire := make(chan rtp.Packet, 4)
	bindSlot(t, out, 100, wire)
	bridge := vcRTCParticipant(t, "bridge:remote", "internal", svc)
	receiver := addRecvonlyAudioTransceiver(t, bridge).Receiver()
	for _, tag := range []byte{'a', 'b'} {
		pub := newSlotInputPublication(t, r, bridge, receiver, "TR_mic", "alice")
		seen, restore := observeSlotInputTap(t, pub.receiver)
		pub.packet(t, 100, tag)
		receive(t, seen)
		waitRoutes(t, r, slotCurrentInput(t, r, "alice"))
		pub.packet(t, 101, tag)
		receive(t, seen)
		require.Equal(t, tag, receive(t, wire).Payload[3])
		out.Report()
		restore()
		pub.track.Close(false)
	}
	// No reliable channel is attached: the slot map is not RTP traffic.
	require.NoError(t, listener.Close(false, types.ParticipantCloseReasonClientRequestLeave, false))
	stop()
	vcRTCRequireBytes(t, before, map[string]uint64{"outgoing": 32})
}
