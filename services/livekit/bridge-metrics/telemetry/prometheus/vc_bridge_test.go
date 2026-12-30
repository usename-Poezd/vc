package prometheus

import (
	"testing"

	promclient "github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"
)

func TestVCBridgeSeries(t *testing.T) {
	require.NoError(t, Init("test", livekit.NodeType_SERVER))
	require.Nil(t, BridgeBytesFor(""))
	require.Nil(t, BridgeBytesFor("LOCAL"))
	families, err := promclient.DefaultGatherer.Gather()
	require.NoError(t, err)
	var bridge, initial []string
	for _, f := range families {
		if f.GetName() != "vc_bridge_bytes_total" && f.GetName() != "livekit_packet_bytes" {
			continue
		}
		require.Equal(t, "COUNTER", f.GetType().String())
		for _, m := range f.Metric {
			labels := make(map[string]string)
			for _, l := range m.Label {
				labels[l.GetName()] = l.GetValue()
			}
			if f.GetName() == "vc_bridge_bytes_total" {
				require.Len(t, labels, 4)
				require.Contains(t, labels, "node_id")
				require.Contains(t, labels, "node_type")
				require.NotNil(t, BridgeBytesFor(labels["network"]))
				bridge = append(bridge, labels["direction"]+":"+labels["network"])
			} else if labels["transmission"] == "initial" && labels["country"] == "" {
				initial = append(initial, labels["direction"])
			}
		}
	}
	require.ElementsMatch(t, []string{"incoming", "outgoing"}, initial)
	require.ElementsMatch(t, []string{
		"incoming:local", "incoming:internal", "incoming:external",
		"outgoing:local", "outgoing:internal", "outgoing:external",
	}, bridge)
}
