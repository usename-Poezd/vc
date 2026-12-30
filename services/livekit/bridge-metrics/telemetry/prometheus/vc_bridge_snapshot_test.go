package prometheus

import (
	"testing"
	"time"

	promclient "github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"
)

func TestVCBridgeBlockedScrape(t *testing.T) {
	require.NoError(t, Init("test", livekit.NodeType_SERVER))
	bridge := BridgeBytesFor("internal")
	IncrementTrackBytes("DE", Outgoing, 100, 10, bridge)

	// Pause the consumer after the first metric. Prometheus can call Write
	// on any of the returned metrics after other reports have arrived.
	collect := func() <-chan promclient.Metric {
		ch := make(chan promclient.Metric)
		go func() {
			traffic.Collect(ch)
			close(ch)
		}()
		return ch
	}
	read := func(ch <-chan promclient.Metric, first promclient.Metric) []string {
		t.Helper()
		var samples []string
		for m := first; m != nil; m = <-ch {
			var sample dto.Metric
			require.NoError(t, m.Write(&sample))
			samples = append(samples, sample.String())
		}
		return samples
	}
	ch := collect()
	before := read(ch, <-ch)
	ch = collect()
	first := <-ch
	written := make(chan struct{})
	go func() {
		IncrementTrackBytes("DE", Outgoing, 200, 30, bridge)
		close(written)
	}()
	select {
	case <-written:
	case <-time.After(2 * time.Second):
		for range ch {
		}
		t.Fatal("a stalled scrape blocked traffic accounting")
	}
	require.ElementsMatch(t, before, read(ch, first), "in-flight scrape must retain its snapshot")
	ch = collect()
	require.NotElementsMatch(t, before, read(ch, <-ch), "next scrape must see the update")
}
