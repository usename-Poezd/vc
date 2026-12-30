package rtc

import (
	"sync"
	"testing"
	"time"

	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/rtc/types"
)

func TestVCBridgeSlotDeltasAndFinalClose(t *testing.T) {
	before := vcRTCBytes(t)
	svc, stop := vcRTCService(t)
	p := vcRTCParticipant(t, "listener", "", svc)
	reports := make(chan uint64, 16)
	p.setTelemetryListener(&vcRTCListener{svc: svc, reports: reports})
	out, err := addSlotOutput(p, "TR_slot", "audio:slots")
	require.NoError(t, err)
	out.Report()
	empty(t, reports)
	at := time.Now().Add(-time.Second).UnixNano()
	// Preserve the existing sender count before Bind, but exclude failed writes.
	out.forward(outputPacket(1, 10, 960, at, false, 'a'), 960)
	wire := make(chan rtp.Packet, 8)
	_, err = out.Bind(slotFailCapture{slotCapture{ssrc: 100, out: wire}})
	require.NoError(t, err)
	out.forward(outputPacket(1, 11, 1920, at+20e6, false, 'x'), 960)
	out.forward(outputPacket(1, 12, 2880, at+40e6, false, 'c'), 960)
	require.Equal(t, byte('c'), receive(t, wire).Payload[3])
	out.Report()
	require.EqualValues(t, 32, receive(t, reports))

	// A late fill changes bytes without advancing the highest sequence number.
	out.forward(outputPacket(1, 11, 1920, at+45e6, true, 'b'), 960)
	require.Equal(t, byte('b'), receive(t, wire).Payload[3])
	out.Report()
	require.EqualValues(t, 16, receive(t, reports))
	out.Report()
	empty(t, reports)

	out.forward(outputPacket(2, 1, 1, at+80e6, false, 'd'), 960)
	require.Equal(t, byte('d'), receive(t, wire).Payload[3])
	var readers sync.WaitGroup
	start := make(chan struct{})
	for range 8 {
		readers.Go(func() { <-start; out.Report() })
	}
	close(start)
	readers.Wait()
	require.EqualValues(t, 16, receive(t, reports))
	empty(t, reports)

	out.forward(outputPacket(2, 2, 961, at+100e6, false, 'e'), 960)
	require.Equal(t, byte('e'), receive(t, wire).Payload[3])
	// No report or periodic tick: Close alone must flush the remaining delta.
	require.NoError(t, p.Close(false, types.ParticipantCloseReasonClientRequestLeave, false))
	require.EqualValues(t, 16, receive(t, reports))
	out.forward(outputPacket(2, 3, 1921, at+120e6, false, 'f'), 960)
	empty(t, wire)
	out.Report()
	empty(t, reports)
	stop()
	vcRTCRequireBytes(t, before, map[string]uint64{"outgoing": 80})
}
