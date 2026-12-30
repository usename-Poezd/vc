package telemetry

import "github.com/livekit/livekit-server/pkg/telemetry/prometheus"

// A final report can outlive its participant and analytics worker.
func (k StatsKey) WithBridgeBytes(b *prometheus.BridgeBytes) StatsKey {
	k.bridgeBytes = b
	return k
}
