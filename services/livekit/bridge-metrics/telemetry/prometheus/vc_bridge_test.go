package prometheus

import (
	"strings"
	"testing"
	"time"

	promclient "github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"
)

func vcSnapshot(t *testing.T, registry *promclient.Registry) map[string]float64 {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	values := make(map[string]float64)
	for _, family := range families {
		for _, metric := range family.Metric {
			labels := make(map[string]string)
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			key := family.GetName() + "/" + labels["direction"] + "/"
			if family.GetName() == "livekit_packet_bytes" {
				key += labels["transmission"] + "/" + labels["country"]
			} else {
				key += labels["network"]
			}
			values[key] = metric.GetCounter().GetValue()
		}
	}
	return values
}

func TestVCBridgeByteAccounting(t *testing.T) {
	require.NoError(t, Init("test", livekit.NodeType_SERVER))
	registry := promclient.NewPedanticRegistry()
	registry.MustRegister(&traffic)
	require.Nil(t, BridgeBytesFor(""))
	require.Nil(t, BridgeBytesFor("LOCAL"))
	type snapshot struct {
		node   [3]uint64
		series map[string]float64
	}
	take := func() snapshot {
		return snapshot{[3]uint64{bytesIn.Load(), bytesOut.Load(), retransmitBytes.Load()}, vcSnapshot(t, registry)}
	}
	check := func(before snapshot, node [3]uint64, want map[string]float64) {
		t.Helper()
		after := take()
		require.Equal(t, node, [3]uint64{
			after.node[0] - before.node[0], after.node[1] - before.node[1], after.node[2] - before.node[2],
		}, "node byte deltas: ingress, egress, retransmit")
		delta := make(map[string]float64)
		for key, value := range after.series {
			if n := value - before.series[key]; n != 0 {
				delta[key] = n
			}
		}
		require.Equal(t, want, delta, "exported counter deltas")
	}

	before := take()
	IncrementTrackBytes("US", Outgoing, 980, 20, nil)
	IncrementTrackBytes("US", Outgoing, 200, 0, BridgeBytesFor("local"))
	IncrementTrackBytes("DE", Outgoing, 450, 50, BridgeBytesFor("internal"))
	IncrementTrackBytes("DE", Outgoing, 250, 50, BridgeBytesFor("external"))
	IncrementTrackBytes("US", Outgoing, 0, 13, BridgeBytesFor("local"))
	IncrementTrackBytes("US", Incoming, 500, 0, BridgeBytesFor("internal"))
	IncrementTrackBytes("DE", Incoming, 20, 0, BridgeBytesFor("external"))
	IncrementTrackBytes("US", Incoming, 33, 0, nil)
	IncrementTrackBytes("DE", Incoming, 0, 0, BridgeBytesFor("local"))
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

	// Transport and FEC must not leak into Bridge counters or count twice.
	before = take()
	IncrementBytes("US", Incoming, 7, false)
	IncrementBytes("DE", Incoming, 11, true)
	IncrementBytes("DE", Outgoing, 13, false)
	IncrementBytes("US", Outgoing, 17, true)
	RecordFECUpstream(3, 2, 1, 700)
	RecordFECDownstream(4, 900)
	check(before, [3]uint64{18, 930, 17}, map[string]float64{
		"livekit_packet_bytes/incoming/initial/US":    7,
		"livekit_packet_bytes/incoming/retransmit/DE": 11,
		"livekit_packet_bytes/outgoing/initial/DE":    13,
		"livekit_packet_bytes/outgoing/retransmit/US": 17,
	})

	// Traffic cannot create participant-, country-, or transmission-specific
	// Bridge series: the exported family always has these six counters.
	families, err := registry.Gather()
	require.NoError(t, err)
	var bridge []string
	for _, family := range families {
		if family.GetName() != "vc_bridge_bytes_total" {
			continue
		}
		require.Equal(t, dto.MetricType_COUNTER, family.GetType())
		for _, metric := range family.Metric {
			labels := make(map[string]string)
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			require.Len(t, labels, 4)
			require.Contains(t, labels, "node_id")
			require.Contains(t, labels, "node_type")
			bridge = append(bridge, labels["direction"]+":"+labels["network"])
		}
	}
	require.ElementsMatch(t, []string{
		"incoming:local", "incoming:internal", "incoming:external",
		"outgoing:local", "outgoing:internal", "outgoing:external",
	}, bridge)
}

func TestVCBridgeConcurrentScrape(t *testing.T) {
	require.NoError(t, Init("test", livekit.NodeType_SERVER))
	registry := promclient.NewPedanticRegistry()
	registry.MustRegister(&traffic)
	collect := func() <-chan promclient.Metric {
		ch := make(chan promclient.Metric)
		go func() {
			traffic.Collect(ch)
			close(ch)
		}()
		return ch
	}
	read := func(ch <-chan promclient.Metric) []string {
		t.Helper()
		var samples []string
		for metric := range ch {
			var sample dto.Metric
			require.NoError(t, metric.Write(&sample))
			samples = append(samples, sample.String())
		}
		return samples
	}
	write := func(reports int) <-chan struct{} {
		done := make(chan struct{})
		go func() {
			defer close(done)
			for range reports {
				IncrementTrackBytes("DE", Incoming, 3, 0, BridgeBytesFor("internal"))
				IncrementTrackBytes("US", Outgoing, 5, 2, BridgeBytesFor("external"))
			}
		}()
		return done
	}
	frozen := read(collect())
	ch := collect()
	first := <-ch // Collect is now blocked sending its already frozen snapshot.
	done := write(1)
	defer func() { <-done }()

	// A stalled consumer must neither block writers nor expose later writes.
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		for range ch {
		}
		t.Fatal("a stalled scrape blocked traffic accounting")
	}
	var sample dto.Metric
	require.NoError(t, first.Write(&sample))
	require.ElementsMatch(t, frozen, append(read(ch), sample.String()))
	before := vcSnapshot(t, registry)
	check := func(current map[string]float64) [2]float64 {
		t.Helper()
		var totals [2]float64
		for i, direction := range []string{"incoming", "outgoing"} {
			var bridge float64
			for key, value := range current {
				if strings.HasPrefix(key, "livekit_packet_bytes/"+direction+"/") {
					totals[i] += value - before[key]
				} else if strings.HasPrefix(key, "vc_bridge_bytes_total/"+direction+"/") {
					bridge += value - before[key]
				}
			}
			require.Equal(t, totals[i], bridge, "packet and Bridge counters must share a snapshot")
		}
		return totals
	}
	done = write(1000)
	for range 16 {
		check(vcSnapshot(t, registry))
	}
	<-done
	require.Equal(t, [2]float64{3000, 7000}, check(vcSnapshot(t, registry)))
}
