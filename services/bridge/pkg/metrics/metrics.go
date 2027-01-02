package metrics

import (
	"fmt"
	"net/http"
	"time"
)

type Metrics struct {
	started  int64
	Internal Traffic
	External Traffic
}

func New() *Metrics {
	return &Metrics{started: time.Now().Unix()}
}

func (m *Metrics) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, `# TYPE process_start_time_seconds gauge
process_start_time_seconds %d
# TYPE bridge_upstream_bytes_total counter
bridge_upstream_bytes_total{direction="incoming",network="internal"} %d
bridge_upstream_bytes_total{direction="outgoing",network="internal"} %d
bridge_upstream_bytes_total{direction="incoming",network="external"} %d
bridge_upstream_bytes_total{direction="outgoing",network="external"} %d
`,
		m.started,
		m.Internal.incoming.Load(),
		m.Internal.outgoing.Load(),
		m.External.incoming.Load(),
		m.External.outgoing.Load(),
	)
}
