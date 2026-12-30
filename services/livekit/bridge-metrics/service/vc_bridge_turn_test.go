package service

import (
	"net"
	"testing"
	"time"

	promclient "github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/telemetry"
	"github.com/livekit/livekit-server/pkg/telemetry/prometheus"
	"github.com/livekit/protocol/livekit"
)

func TestVCBridgeEmbeddedTURN(t *testing.T) {
	require.NoError(t, prometheus.Init("test", livekit.NodeType_SERVER))
	bytes := func() map[string]uint64 {
		t.Helper()
		families, err := promclient.DefaultGatherer.Gather()
		require.NoError(t, err)
		result := make(map[string]uint64)
		for _, f := range families {
			if f.GetName() != "livekit_packet_bytes" && f.GetName() != "vc_bridge_bytes_total" {
				continue
			}
			for _, m := range f.Metric {
				var direction, network string
				for _, l := range m.Label {
					switch l.GetName() {
					case "direction":
						direction = l.GetValue()
					case "network":
						network = ":" + l.GetValue()
					}
				}
				result[direction+network] += uint64(m.GetCounter().GetValue())
			}
		}
		return result
	}
	before := bytes()
	peer := listenUDP(t)
	relay := allocateTestTurnRelay(t, false, peer.LocalAddr().(*net.UDPAddr).Port)
	exchange := func(src, dst net.PacketConn, addr net.Addr, data string) net.Addr {
		t.Helper()
		_, err := src.WriteTo([]byte(data), addr)
		require.NoError(t, err)
		require.NoError(t, dst.SetReadDeadline(time.Now().Add(2*time.Second)))
		var buf [64]byte
		n, from, err := dst.ReadFrom(buf[:])
		require.NoError(t, err)
		require.Equal(t, data, string(buf[:n]))
		return from
	}
	from := exchange(relay, peer, peer.LocalAddr(), "to media")
	exchange(peer, relay, from, "from media")
	require.Equal(t, before, bytes(), "non-standalone TURN is not another SFU byte source")
	svc := telemetry.NewTelemetryService(nil, telemetry.NullAnalyticService{})
	for stream, n := range map[livekit.StreamType]uint64{livekit.StreamType_UPSTREAM: 120, livekit.StreamType_DOWNSTREAM: 240} {
		key := telemetry.StatsKeyForTrack("", stream, "PA_relay", "TR_media", livekit.TrackSource_CAMERA, livekit.TrackType_VIDEO)
		svc.TrackStats("RM_turn", "turn", key.WithBridgeBytes(prometheus.BridgeBytesFor("internal")), &livekit.AnalyticsStat{
			Streams: []*livekit.AnalyticsStream{{PrimaryPackets: 1, PrimaryBytes: n}},
		})
	}
	svc.Stop()
	before["incoming"] += 120
	before["incoming:internal"] += 120
	before["outgoing"] += 240
	before["outgoing:internal"] += 240
	require.Equal(t, before, bytes())
}
