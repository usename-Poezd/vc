package prometheus

import (
	"maps"
	"sync"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/livekit/protocol/livekit"
)

type packetSeries struct {
	direction    Direction
	transmission TransmissionType
	country      string
}

// A session retains a pointer to one of the three permanent counter pairs.
// Only network is immutable; the collector's mutex protects both counts.
type BridgeBytes struct {
	network            string
	incoming, outgoing uint64
}

type trafficCollector struct {
	packetDesc, bridgeDesc *prometheus.Desc
	mu                     sync.Mutex
	packets                map[packetSeries]uint64
	bridge                 [3]BridgeBytes
}

var traffic = trafficCollector{
	bridge: [3]BridgeBytes{{network: "local"}, {network: "internal"}, {network: "external"}},
}

func initTrafficStats(nodeID string, nodeType livekit.NodeType) {
	labels := prometheus.Labels{"node_id": nodeID, "node_type": nodeType.String()}
	traffic.packetDesc = prometheus.NewDesc(
		prometheus.BuildFQName(livekitNamespace, "packet", "bytes"), "", promPacketLabels, labels,
	)
	traffic.bridgeDesc = prometheus.NewDesc(
		"vc_bridge_bytes_total", "Bytes exchanged with Bridge participants by SFU direction and network.",
		[]string{"direction", "network"}, labels,
	)
	traffic.packets = map[packetSeries]uint64{
		{Incoming, TransmissionInitial, ""}: 0,
		{Outgoing, TransmissionInitial, ""}: 0,
	}
	prometheus.MustRegister(&traffic)
}

func BridgeBytesFor(network string) *BridgeBytes {
	for i := range traffic.bridge {
		if traffic.bridge[i].network == network {
			return &traffic.bridge[i]
		}
	}
	return nil
}

// Commit the entire report together. Upstream RTX is already part of initial.
func IncrementTrackBytes(country string, direction Direction, initial, retransmit uint64, bridge *BridgeBytes) {
	traffic.mu.Lock()
	defer traffic.mu.Unlock()
	incrementBytesLocked(country, direction, initial, false)
	if retransmit != 0 {
		incrementBytesLocked(country, direction, retransmit, true)
	}
	if bridge != nil {
		if direction == Incoming {
			bridge.incoming += initial + retransmit
		} else {
			bridge.outgoing += initial + retransmit
		}
	}
}

func (c *trafficCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.packetDesc
	ch <- c.bridgeDesc
}

func (c *trafficCollector) Collect(ch chan<- prometheus.Metric) {
	// Prometheus may read a metric long after Collect returns. Freeze the
	// numbers, then release writers before formatting or sending anything.
	c.mu.Lock()
	packets, bridge := maps.Clone(c.packets), c.bridge
	c.mu.Unlock()

	for key, n := range packets {
		ch <- prometheus.MustNewConstMetric(c.packetDesc, prometheus.CounterValue, float64(n),
			string(key.direction), string(key.transmission), key.country)
	}
	for _, b := range bridge {
		ch <- prometheus.MustNewConstMetric(c.bridgeDesc, prometheus.CounterValue, float64(b.incoming), string(Incoming), b.network)
		ch <- prometheus.MustNewConstMetric(c.bridgeDesc, prometheus.CounterValue, float64(b.outgoing), string(Outgoing), b.network)
	}
}
