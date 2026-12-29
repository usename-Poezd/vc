package videolayerselector

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	dd "github.com/livekit/livekit-server/pkg/sfu/rtpextension/dependencydescriptor"
	"github.com/livekit/protocol/logger"
)

func TestDependencyDescriptorRelayIndependentLayers(t *testing.T) {
	for _, relay := range []bool{false, true} {
		selector := NewDependencyDescriptor(logger.GetLogger())
		selector.IncludeLowerTargets = relay
		target := buffer.VideoLayer{Spatial: 1}
		selector.SetTarget(target)
		frames := createDDFrames(buffer.VideoLayer{Spatial: 2}, 10)
		require.True(t, selector.Select(frames[0], 0).IsSelected)

		// Три независимых дельта-кадра для одного изображения. S2 выше цели подписки.
		for spatial, packet := range frames[1:4] {
			desc := packet.DependencyDescriptor.Descriptor
			desc.FirstPacketInFrame, desc.LastPacketInFrame = true, true
			dtis := desc.FrameDependencies.DecodeTargetIndications
			clear(dtis)
			dtis[spatial] = dd.DecodeTargetRequired
			packet.ExtTimestamp = 3000
			result := selector.Select(packet, 0)
			require.Equal(t, spatial == 1 || (relay && spatial == 0), result.IsSelected)
			require.Equal(t, spatial == 1, result.RTPMarker)
			require.Equal(t, target, selector.GetCurrent())
		}
	}
}
