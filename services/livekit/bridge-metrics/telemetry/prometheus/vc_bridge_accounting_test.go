package prometheus

import (
	"strings"
	"testing"

	promclient "github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"
)

func TestVCBridgeByteAccounting(t *testing.T) {
	require.NoError(t, Init("test", livekit.NodeType_SERVER))

	type snapshot struct {
		node   [3]uint64
		series map[string]float64
	}
	labelNames := map[string][]string{
		"livekit_packet_bytes":  {"direction", "transmission", "country"},
		"vc_bridge_bytes_total": {"direction", "network"},
		"livekit_fec_bytes":     {"direction", "type"},
		"livekit_fec_total":     {"direction", "type"},
	}
	take := func() snapshot {
		s := snapshot{
			node:   [3]uint64{bytesIn.Load(), bytesOut.Load(), retransmitBytes.Load()},
			series: make(map[string]float64),
		}
		families, err := promclient.DefaultGatherer.Gather()
		require.NoError(t, err)
		for _, family := range families {
			names, ok := labelNames[family.GetName()]
			if !ok {
				continue
			}
			require.Equal(t, "COUNTER", family.GetType().String())
			for _, metric := range family.Metric {
				labels := make(map[string]string, len(metric.Label))
				for _, label := range metric.Label {
					labels[label.GetName()] = label.GetValue()
				}
				require.Len(t, labels, len(names)+2)
				require.Contains(t, labels, "node_id")
				require.Contains(t, labels, "node_type")
				parts := []string{family.GetName()}
				for _, name := range names {
					require.Contains(t, labels, name)
					parts = append(parts, labels[name])
				}
				key := strings.Join(parts, "/")
				require.NotContains(t, s.series, key)
				s.series[key] = metric.GetCounter().GetValue()
			}
		}
		return s
	}
	check := func(before snapshot, node [3]uint64, want map[string]float64) {
		t.Helper()
		after := take()
		require.Equal(t, node, [3]uint64{
			after.node[0] - before.node[0],
			after.node[1] - before.node[1],
			after.node[2] - before.node[2],
		}, "node byte deltas: ingress, egress, retransmit")
		for key := range before.series {
			require.Contains(t, after.series, key, "existing series must survive")
		}
		delta := make(map[string]float64)
		for key, value := range after.series {
			if n := value - before.series[key]; n != 0 {
				delta[key] = n
			}
		}
		require.Equal(t, want, delta, "exported counter deltas")
	}

	before := take()
	for _, direction := range []Direction{Incoming, Outgoing} {
		for _, network := range []string{"", "local", "internal", "external"} {
			IncrementTrackBytes("US", direction, 0, 0, BridgeBytesFor(network))
		}
		IncrementBytes("DE", direction, 0, false)
		IncrementBytes("DE", direction, 0, true)
	}
	check(before, [3]uint64{}, map[string]float64{})

	before = take()
	IncrementTrackBytes("US", Outgoing, 980, 20, nil)
	IncrementTrackBytes("US", Outgoing, 200, 0, BridgeBytesFor("local"))
	IncrementTrackBytes("DE", Outgoing, 450, 50, BridgeBytesFor("internal"))
	IncrementTrackBytes("DE", Outgoing, 250, 50, BridgeBytesFor("external"))
	IncrementTrackBytes("US", Outgoing, 0, 13, BridgeBytesFor("local"))
	IncrementTrackBytes("US", Incoming, 500, 0, BridgeBytesFor("internal"))
	IncrementTrackBytes("DE", Incoming, 20, 0, BridgeBytesFor("external"))
	IncrementTrackBytes("US", Incoming, 33, 0, nil)
	check(before, [3]uint64{553, 2013, 133}, map[string]float64{
		"livekit_packet_bytes/outgoing/initial/US":    1180,
		"livekit_packet_bytes/outgoing/retransmit/US": 33,
		"livekit_packet_bytes/outgoing/initial/DE":    700,
		"livekit_packet_bytes/outgoing/retransmit/DE": 100,
		"livekit_packet_bytes/incoming/initial/US":    533,
		"livekit_packet_bytes/incoming/initial/DE":    20,
		"vc_bridge_bytes_total/outgoing/local":        213,
		"vc_bridge_bytes_total/outgoing/internal":     500,
		"vc_bridge_bytes_total/outgoing/external":     300,
		"vc_bridge_bytes_total/incoming/internal":     500,
		"vc_bridge_bytes_total/incoming/external":     20,
	})

	// Standalone transport contributes to total bytes, never to Bridge bytes.
	before = take()
	IncrementBytes("US", Incoming, 7, false)
	IncrementBytes("DE", Incoming, 11, true)
	IncrementBytes("DE", Outgoing, 13, false)
	IncrementBytes("US", Outgoing, 17, true)
	check(before, [3]uint64{18, 30, 17}, map[string]float64{
		"livekit_packet_bytes/incoming/initial/US":    7,
		"livekit_packet_bytes/incoming/retransmit/DE": 11,
		"livekit_packet_bytes/outgoing/initial/DE":    13,
		"livekit_packet_bytes/outgoing/retransmit/US": 17,
	})

	// FEC retains its node accounting but is separate from packet/Bridge bytes.
	before = take()
	RecordFECUpstream(3, 2, 1, 700)
	RecordFECDownstream(4, 900)
	check(before, [3]uint64{0, 900, 0}, map[string]float64{
		"livekit_fec_total/incoming/received":  3,
		"livekit_fec_total/incoming/recovered": 2,
		"livekit_fec_total/incoming/discarded": 1,
		"livekit_fec_bytes/incoming/received":  700,
		"livekit_fec_total/outgoing/sent":      4,
		"livekit_fec_bytes/outgoing/sent":      900,
	})
}
