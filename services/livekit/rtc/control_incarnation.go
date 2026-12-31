package rtc

import (
	"errors"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

var controlProcess struct {
	once    sync.Once
	started float64
}

// Read the actual process collector, not wall-clock initialization time or a
// cached Agent snapshot. This is the exact source exported by /metrics.
func controlProcessStartedAt() float64 {
	controlProcess.once.Do(func() {
		metrics := make(chan prometheus.Metric)
		go func() {
			prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}).Collect(metrics)
			close(metrics)
		}()
		for metric := range metrics {
			if !strings.Contains(metric.Desc().String(), `fqName: "process_start_time_seconds"`) {
				continue
			}
			var value dto.Metric
			if metric.Write(&value) == nil && value.Gauge != nil {
				controlProcess.started = value.Gauge.GetValue()
			}
		}
	})
	return controlProcess.started
}

// ControlIncarnation fences stale routes even before Node Agent has observed a
// Root restart. Edge transports still need their exact bootstrapped Bridge pair.
func ControlIncarnation(root, expected string) error {
	epoch, err := strconv.ParseFloat(expected, 64)
	if err != nil || math.IsNaN(epoch) || math.IsInf(epoch, 0) || epoch <= 0 {
		return errors.New("invalid_root_incarnation")
	}
	if root == os.Getenv("NODE_ID") && epoch != controlProcessStartedAt() {
		return errors.New("stale_root_incarnation")
	}
	return nil
}
