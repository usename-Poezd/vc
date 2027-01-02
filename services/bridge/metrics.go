package main

import (
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/pion/interceptor"
	"github.com/pion/rtp"
)

type metrics struct {
	started            int64
	internal, external traffic
}

func newMetrics() *metrics { return &metrics{started: time.Now().Unix()} }

func (m *metrics) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, "# TYPE process_start_time_seconds gauge\nprocess_start_time_seconds %d\n# TYPE bridge_upstream_bytes_total counter\n", m.started)
	for _, series := range []struct {
		network  string
		counters *traffic
	}{{"internal", &m.internal}, {"external", &m.external}} {
		fmt.Fprintf(w, "bridge_upstream_bytes_total{direction=\"incoming\",network=\"%s\"} %d\nbridge_upstream_bytes_total{direction=\"outgoing\",network=\"%s\"} %d\n",
			series.network, series.counters.incoming.Load(), series.network, series.counters.outgoing.Load())
	}
}

func (m *metrics) factories(network string, feedback *feedbackRouter) []interceptor.Factory {
	if network == "local" {
		return []interceptor.Factory{feedback}
	}
	counters := &m.external
	if network == "internal" {
		counters = &m.internal
	}
	// The first factory is closest to SRTP, inside the SDK NACK responder.
	return []interceptor.Factory{counters, feedback}
}

type traffic struct {
	interceptor.NoOp
	incoming, outgoing atomic.Uint64
}

// Both PCs and all Rooms of this class share these process-lifetime counters.
func (t *traffic) NewInterceptor(string) (interceptor.Interceptor, error) { return t, nil }

func (t *traffic) BindRemoteStream(_ *interceptor.StreamInfo, reader interceptor.RTPReader) interceptor.RTPReader {
	return interceptor.RTPReaderFunc(func(buf []byte, a interceptor.Attributes) (int, interceptor.Attributes, error) {
		n, a, err := reader.Read(buf, a)
		if err == nil && n > 0 {
			t.incoming.Add(uint64(n))
		}
		return n, a, err
	})
}

func (t *traffic) BindLocalStream(_ *interceptor.StreamInfo, writer interceptor.RTPWriter) interceptor.RTPWriter {
	return interceptor.RTPWriterFunc(func(h *rtp.Header, payload []byte, a interceptor.Attributes) (int, error) {
		size := h.MarshalSize() + len(payload) + int(h.PaddingSize)
		n, err := writer.Write(h, payload, a)
		if err == nil && n > 0 {
			t.outgoing.Add(uint64(size))
		}
		return n, err
	})
}
