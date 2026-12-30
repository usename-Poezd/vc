package telemetry

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"
)

func TestVCBridgeConcurrentScrape(t *testing.T) {
	const producers, reports = 4, 1000
	svc := vcService(t)
	networks := []string{"local", "internal", "external"}
	directions := []string{"incoming", "outgoing"}
	streams := []livekit.StreamType{livekit.StreamType_UPSTREAM, livekit.StreamType_DOWNSTREAM}
	for _, stream := range streams {
		svc.TrackStats("RM_warm", "warm", vcVideoKey("DE", stream, "PA_warm", "local"), vcStat(1, 1, 1))
	}
	vcBarrier(t, svc)

	handler := promhttp.Handler()
	scrape := func() *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		return w
	}
	parse := func(w *httptest.ResponseRecorder) map[string]uint64 {
		t.Helper()
		require.Equal(t, http.StatusOK, w.Code)
		parser := expfmt.NewTextParser(model.UTF8Validation)
		families, err := parser.TextToMetricFamilies(w.Body)
		require.NoError(t, err)
		return vcFamilySnapshot(t, []*dto.MetricFamily{families["livekit_packet_bytes"], families["vc_bridge_bytes_total"]})
	}
	before := parse(scrape())
	start, resume := make(chan struct{}), make(chan struct{})
	var midpoint, finished sync.WaitGroup
	midpoint.Add(producers)
	finished.Add(producers)
	totals := make([]map[string]uint64, producers)
	for producer := range producers {
		go func() {
			defer finished.Done()
			room := &livekit.Room{Sid: fmt.Sprintf("RM_load_%d", producer), Name: "load"}
			want := make(map[string]uint64)
			totals[producer] = want
			<-start
			for i := 0; i < reports; i += 100 {
				p := &livekit.ParticipantInfo{Sid: fmt.Sprintf("PA_%d_%d", producer, i), Identity: "bridge:load"}
				guard := &ReferenceGuard{}
				svc.ParticipantJoined(t.Context(), room, p, nil, nil, false, guard)
				for j := range 100 {
					d := (producer + j) % 2
					network := networks[(producer+i+j)%len(networks)]
					key := vcVideoKey("DE", streams[d], livekit.ParticipantID(p.Sid), network)
					n := uint64(100 + producer + j)
					svc.TrackStats(livekit.RoomID(room.Sid), "load", key, vcStat(n, 5, 7))
					want[directions[d]] += n + 12
					want[directions[d]+":"+network] += n + 12
				}
				svc.ParticipantLeft(t.Context(), room, p, false, guard)
				if i == 0 {
					svc.enqueue(midpoint.Done)
					<-resume
				}
			}
		}()
	}

	stop := make(chan struct{})
	samples := make(chan []*httptest.ResponseRecorder, 1)
	go func() {
		var all []*httptest.ResponseRecorder
		close(start)
		midpoint.Wait()
		// Complete a scrape before the second wave even on a single CPU.
		all = append(all, scrape())
		close(resume)
		for {
			select {
			case <-stop:
				samples <- all
				return
			default:
				all = append(all, scrape())
			}
		}
	}()
	finished.Wait()
	vcBarrier(t, svc)
	close(stop)
	all := <-samples
	all = append(all, scrape())
	previous := before
	var violations [2]int
	for interval, sample := range all {
		current := parse(sample)
		for key, value := range previous {
			require.GreaterOrEqual(t, current[key], value, key)
		}
		for i, direction := range directions {
			var bridge uint64
			for _, network := range networks {
				key := direction + ":" + network
				bridge += current[key] - previous[key]
			}
			// Every byte in this workload belongs to a Bridge. A split
			// snapshot in either direction is a regression, even at peak load.
			total := current[direction] - previous[direction]
			if bridge != total {
				violations[i]++
				t.Errorf("%s interval %d: Bridge delta %d, total delta %d", direction, interval, bridge, total)
			}
			if interval == 0 {
				require.Positive(t, total, "first scrape must include the first wave")
			}
		}
		previous = current
	}
	want := make(map[string]uint64)
	for _, values := range totals {
		for k, n := range values {
			want[k] += n
		}
	}
	vcDelta(t, before, previous, want)
	for i, direction := range directions {
		t.Logf("%s: %d mismatches / %d comparable intervals (%.2f%%)", direction, violations[i], len(all), 100*float64(violations[i])/float64(len(all)))
	}
}
