package agent

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const idleMetrics = `# TYPE livekit_node_packet_total gauge
livekit_node_packet_total{type="out",node_id="LK_A"} 0
# TYPE livekit_room_total gauge
livekit_room_total{node_id="LK_A"} 0
# TYPE livekit_participant_total gauge
livekit_participant_total{node_id="LK_A"} 0
`

func TestSFUProcessIdentityComesFromMetricsNotAgentLifetime(t *testing.T) {
	text := idleMetrics + "# TYPE process_start_time_seconds gauge\nprocess_start_time_seconds 1798000000.125\n"
	first, err := parseMetrics(strings.NewReader(text))
	if err != nil || first.startedAt == nil || *first.startedAt != 1798000000.125 {
		t.Fatalf("SFU start timestamp not captured: %v", err)
	}
	// Повторное создание парсера (в том числе после рестарта Agent) не меняет SFU.
	second, err := parseMetrics(strings.NewReader(text))
	if err != nil || !sameProcess(first.startedAt, second.startedAt) {
		t.Fatal("agent lifetime changed process identity")
	}
	restarted, err := parseMetrics(strings.NewReader(strings.Replace(text, "1798000000.125", "1798000001.25", 1)))
	if err != nil || sameProcess(first.startedAt, restarted.startedAt) {
		t.Fatal("SFU restart did not change process identity")
	}
	unknown, err := parseMetrics(strings.NewReader(idleMetrics))
	if err != nil || unknown.startedAt != nil || sameProcess(first.startedAt, unknown.startedAt) {
		t.Fatal("absent process metric must leave process identity unknown")
	}
}

func TestSFUProcessMetricRejectsMalformedOrAmbiguousIdentity(t *testing.T) {
	for _, exposition := range []string{
		"# TYPE process_start_time_seconds gauge\nprocess_start_time_seconds 0\n",
		"# TYPE process_start_time_seconds gauge\nprocess_start_time_seconds -1\n",
		"# TYPE process_start_time_seconds gauge\nprocess_start_time_seconds NaN\n",
		"# TYPE process_start_time_seconds gauge\nprocess_start_time_seconds +Inf\n",
		"# TYPE process_start_time_seconds counter\nprocess_start_time_seconds 1798000000\n",
		"# TYPE process_start_time_seconds gauge\nprocess_start_time_seconds{instance=\"a\"} 1798000000\nprocess_start_time_seconds{instance=\"b\"} 1798000000\n",
	} {
		if _, err := parseMetrics(strings.NewReader(idleMetrics + exposition)); err == nil {
			t.Fatal("invalid SFU process identity accepted")
		}
	}
}

func TestIdleLiveKitBeforeFirstStreamProvidesZeroRate(t *testing.T) {
	m, err := parseMetrics(strings.NewReader(idleMetrics))
	if err != nil {
		t.Fatal(err)
	}
	if m.rooms == nil || *m.rooms != 0 || m.participants == nil || *m.participants != 0 {
		t.Fatal("observed zero activity must remain known")
	}

	if m.tracks != nil {
		t.Fatal("absent lazy track gauge must remain unknown")
	}

	if len(m.bytes) != 1 {
		t.Fatal("explicit zero packets must provide valid zero byte point")
	}

	w := counterWindow{duration: 6 * time.Second}
	start := time.Unix(100, 0)

	used, avail := uplink(&w, start, m.bytes, 100)
	if used != nil || avail != nil {
		t.Fatal("even idle startup requires two points")
	}

	used, avail = uplink(&w, start.Add(time.Second), m.bytes, 100)
	closeFloat(t, used, 0)
	closeFloat(t, avail, 100)
}

func TestMissingBytesRequireExplicitZeroOutgoingPacketGauge(t *testing.T) {
	for _, text := range []string{
		"", "# unrelated exposition\n",
		strings.ReplaceAll(idleMetrics, `type="out"`, `type="in"`),
		strings.Replace(idleMetrics, `} 0`, `} 10`, 1),
		"# TYPE livekit_room_total gauge\nlivekit_room_total{node_id=\"LK_A\"} 0\n",
	} {
		m, err := parseMetrics(strings.NewReader(text))
		if err != nil {
			t.Fatal(err)
		}
		if len(m.bytes) != 0 {
			t.Fatal("missing outgoing source was fabricated as zero")
		}
	}
}

func TestOutgoingBytesSumAllTransmissionsAndResetWhenLazySeriesAppear(t *testing.T) {
	m, err := parseMetrics(strings.NewReader(idleMetrics + `# TYPE livekit_packet_bytes counter
livekit_packet_bytes{node_id="LK_A",direction="outgoing",transmission="initial",country="a"} 100
livekit_packet_bytes{country="b",direction="outgoing",node_id="LK_A",transmission="retransmit"} 20
livekit_packet_bytes{node_id="LK_A",direction="incoming",transmission="initial",country="a"} 999999
# TYPE livekit_track_published_total gauge
livekit_track_published_total{node_id="LK_A",kind="audio"} 2
livekit_track_published_total{kind="video",node_id="LK_A"} 3
`))
	if err != nil {
		t.Fatal(err)
	}
	if len(m.bytes) != 2 || m.tracks == nil || *m.tracks != 5 {
		t.Fatal("outgoing transmission or published-track aggregation failed")
	}

	w := counterWindow{duration: 6 * time.Second}
	start := time.Unix(100, 0)
	uplink(&w, start, map[string]float64{"idle:LK_A": 0}, 100)

	if used, _ := uplink(&w, start.Add(time.Second), m.bytes, 100); used != nil {
		t.Fatal("new byte series must replace idle baseline")
	}

	next := make(map[string]float64, len(m.bytes))
	for k, v := range m.bytes {
		next[k] = v + 125000
	}

	used, _ := uplink(&w, start.Add(2*time.Second), next, 100)
	closeFloat(t, used, 2)
}

func TestPacketLossIncludesOnlyOutgoingObservations(t *testing.T) {
	text := `# TYPE livekit_packet_loss_percent histogram
livekit_packet_loss_percent_sum{node_id="LK_A",direction="outgoing",source="camera"} 5
livekit_packet_loss_percent_count{node_id="LK_A",direction="outgoing",source="camera"} 10
livekit_packet_loss_percent_sum{node_id="LK_A",direction="incoming",source="camera"} 10000
livekit_packet_loss_percent_count{node_id="LK_A",direction="incoming",source="camera"} 20
`

	m, err := parseMetrics(strings.NewReader(text))
	if err != nil {
		t.Fatal(err)
	}
	if len(m.loss) != 2 {
		t.Fatal("incoming packet loss leaked into outgoing estimate")
	}

	for k, v := range m.loss {
		if k[0] == 's' && v != 5 || k[0] == 'c' && v != 10 {
			t.Fatal("wrong histogram values")
		}
	}
}

func TestMalformedMetricsNeverProveIdle(t *testing.T) {
	for _, text := range []string{
		idleMetrics + "not a valid metric line\n",
		strings.Replace(idleMetrics, `} 0`, `} NaN`, 1),
		strings.Replace(idleMetrics, `} 0`, `} -1`, 1),
		strings.Replace(idleMetrics, `node_id="LK_A"} 0`, `node_id="LK_B"} 0`, 1),
		strings.Replace(idleMetrics, `node_id="LK_A"`, `wrong_id="LK_A"`, 1),
		idleMetrics + "livekit_room_total{node_id=\"LK_A\"} 0\n",
		idleMetrics + "# TYPE livekit_packet_bytes counter\nlivekit_packet_bytes{node_id=\"LK_A\",direction=\"outgoing\"} NaN\n",
		"# TYPE livekit_room_total gauge\nlivekit_room_total{node_id=\"LK_A\"} 0.5\n",
	} {
		if _, err := parseMetrics(strings.NewReader(text)); err == nil {
			t.Fatal("malformed or ambiguous metrics were accepted")
		}
	}

	if _, err := parseMetrics(strings.NewReader("# " + strings.Repeat("x", maxMetricsBytes))); err == nil {
		t.Fatal("oversized response accepted")
	}
}

func TestHealthHTTP200OnlyWithoutFollowingRedirects(t *testing.T) {
	for _, code := range []int{200, 204, 302, 503} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Location", "/healthy")
				w.WriteHeader(code)
			}))
			defer server.Close()

			if ok := healthCheck(context.Background(), httpClient(time.Second), server.URL); ok != (code == 200) {
				t.Fatal("wrong HTTP liveness decision")
			}
		})
	}
}

func TestMetricsFailureDoesNotChangeSFUHealth(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := httpClient(time.Second)

	if _, err := scrape(context.Background(), client, server.URL+"/metrics"); err == nil {
		t.Fatal("failed scrape accepted")
	}

	if !healthCheck(context.Background(), client, server.URL) {
		t.Fatal("healthy HTTP endpoint became unhealthy on scrape error")
	}
}
