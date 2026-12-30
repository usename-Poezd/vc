package rtc

import (
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/telemetry"
	"github.com/livekit/livekit-server/pkg/telemetry/prometheus"
	"github.com/livekit/protocol/livekit"
)

func IsBridgeIdentity(id string) bool {
	return isBridgeIdentity(id)
}

func (p *ParticipantImpl) BridgeNetwork() string {
	return p.params.BridgeNetwork
}

type bridgeTelemetryListener struct {
	types.ParticipantTelemetryListener
	bytes *prometheus.BridgeBytes
}

func (l *bridgeTelemetryListener) OnTrackStats(key telemetry.StatsKey, stat *livekit.AnalyticsStat) {
	l.ParticipantTelemetryListener.OnTrackStats(key.WithBridgeBytes(l.bytes), stat)
}

// SetBridgeNetwork runs before resolving the room and participant starts the worker.
func (s *BytesSignalStats) SetBridgeNetwork(network string) {
	s.bridgeBytes = prometheus.BridgeBytesFor(network)
}
