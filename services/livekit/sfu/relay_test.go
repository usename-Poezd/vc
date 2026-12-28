package sfu

import (
	"testing"

	"github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	dd "github.com/livekit/livekit-server/pkg/sfu/rtpextension/dependencydescriptor"
	"github.com/livekit/livekit-server/pkg/sfu/testutils"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
)

func TestForwarderVP9PaddingBeforeKeyFrame(t *testing.T) {
	f := NewForwarder(webrtc.RTPCodecTypeVideo, logger.GetLogger(), true, true, true, nil)
	f.DetermineCodec(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP9, ClockRate: 90000},
		[]webrtc.RTPHeaderExtensionParameter{{URI: dd.ExtensionURI}},
		livekit.VideoLayer_MULTIPLE_SPATIAL_LAYERS_PER_STREAM,
	)
	f.vls.SetTarget(buffer.VideoLayer{Spatial: 0, Temporal: 0})
	padding, err := testutils.GetTestExtPacket(&testutils.TestExtPacketParams{SequenceNumber: 9, SSRC: 0x12345678})
	require.NoError(t, err)
	padding.Packet.Payload = nil
	padding.Packet.Padding = true
	tp, err := f.GetTranslationParams(padding, 0)
	require.NoError(t, err)
	require.True(t, tp.shouldDrop)

	key := testKeyFrameDescriptor(t)
	packet := testDDPacket(t, key, 10, 100, 0, true)
	packet.VP8 = nil
	ext := packet.DependencyDescriptor
	ext.DecodeTargets = buffer.ProcessFrameDependencyStructure(key.AttachedStructure)
	ext.ExtKeyFrameNum = ext.ExtFrameNum
	ext.StructureUpdated, ext.ActiveDecodeTargetsUpdated = true, true
	mask := uint32(1)
	ext.Descriptor.ActiveDecodeTargetsBitmask = &mask
	tp, err = f.GetTranslationParams(packet, 0)
	require.NoError(t, err)
	require.False(t, tp.shouldDrop)
	require.NotEmpty(t, tp.ddBytesSpill)
}
