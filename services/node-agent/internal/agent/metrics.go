package agent

import (
	"errors"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
)

const maxMetricsBytes = 4 << 20

type livekitMetrics struct {
	startedAt                   *float64
	bytes                       map[string]float64
	loss                        map[string]float64
	rooms, participants, tracks *int64
}

// Идентичность узла и признак простоя проверяются совместно для всех семейств ответа.
type metricsParser struct {
	metrics         livekitMetrics
	nodeID          string
	zeroPackets     bool
	packetGaugeSeen bool
}

func parseMetrics(reader io.Reader) (livekitMetrics, error) {
	limited := &io.LimitedReader{R: reader, N: maxMetricsBytes + 1}
	var parser expfmt.TextParser
	families, err := parser.TextToMetricFamilies(limited)
	if err != nil || limited.N <= 0 {
		return livekitMetrics{}, errors.New("invalid or oversized Prometheus response")
	}

	p := metricsParser{metrics: livekitMetrics{bytes: make(map[string]float64), loss: make(map[string]float64)}}
	// Этот показатель принадлежит процессу SFU, а не времени запуска Agent.
	// Отсутствие источника оставляет идентичность неизвестной и закрывает размещение.
	if family := families["process_start_time_seconds"]; family != nil {
		if len(family.Metric) != 1 || family.Metric[0].Gauge == nil {
			return livekitMetrics{}, errors.New("ambiguous SFU process start time")
		}
		started := family.Metric[0].GetGauge().GetValue()
		if !finite(started) || started <= 0 {
			return livekitMetrics{}, errors.New("invalid SFU process start time")
		}
		p.metrics.startedAt = &started
	}
	for _, name := range []string{"livekit_packet_bytes", "livekit_packet_loss_percent", "livekit_node_packet_total", "livekit_room_total", "livekit_participant_total", "livekit_track_published_total"} {
		if family := families[name]; family != nil {
			if err := p.parseFamily(name, family); err != nil {
				return livekitMetrics{}, err
			}
		}
	}

	if len(p.metrics.bytes) == 0 && p.zeroPackets {
		p.metrics.bytes["idle:"+p.nodeID] = 0
	}

	return p.metrics, nil
}

func (p *metricsParser) parseFamily(name string, family *dto.MetricFamily) error {
	var gaugeSum float64
	gaugePresent := false
	seen := make(map[string]struct{}, len(family.Metric))

	for _, metric := range family.Metric {
		series, err := p.identifySeries(metric)
		if err != nil {
			return err
		}

		if _, duplicate := seen[series.key]; duplicate {
			return errors.New("duplicate LiveKit metric series")
		}
		seen[series.key] = struct{}{}

		switch name {
		case "livekit_packet_bytes":
			err = p.addOutgoingBytes(series, metric)

		case "livekit_packet_loss_percent":
			err = p.addPacketLoss(series, metric)

		case "livekit_node_packet_total":
			err = p.observeOutgoingPackets(series, metric)

		default:
			var value float64
			value, err = activityGauge(metric)
			if err == nil {
				gaugeSum += value
				gaugePresent = true
			}
		}

		if err != nil {
			return err
		}
	}

	if gaugePresent {
		return p.setActivity(name, gaugeSum)
	}

	return nil
}

type metricSeries struct {
	key, direction, packetType string
}

// Полный отсортированный набор меток задаёт ряд, в том числе для входящего трафика.
// Проверки идентичности и дублей выполняются до отбора исходящих измерений.
func (p *metricsParser) identifySeries(metric *dto.Metric) (metricSeries, error) {
	labels := make([]string, 0, len(metric.Label))
	var series metricSeries
	var id string

	for _, label := range metric.Label {
		key, value := label.GetName(), label.GetValue()
		labels = append(labels, key+"="+strconv.Quote(value))

		switch key {
		case "direction":
			series.direction = value
		case "type":
			series.packetType = value
		case "node_id":
			id = value
		}
	}

	if id == "" {
		return metricSeries{}, errors.New("LiveKit metric has no node identity")
	}
	if p.nodeID != "" && p.nodeID != id {
		return metricSeries{}, errors.New("metrics endpoint contains more than one LiveKit node")
	}
	p.nodeID = id

	sort.Strings(labels)
	for i := 1; i < len(labels); i++ {
		previous, _, _ := strings.Cut(labels[i-1], "=")
		current, _, _ := strings.Cut(labels[i], "=")
		if previous == current {
			return metricSeries{}, errors.New("duplicate LiveKit metric label")
		}
	}

	series.key = strings.Join(labels, ",")
	return series, nil
}

func (p *metricsParser) addOutgoingBytes(series metricSeries, metric *dto.Metric) error {
	if series.direction != "outgoing" {
		return nil
	}
	if metric.Counter == nil {
		return errors.New("outgoing bytes are not a counter")
	}

	value := metric.GetCounter().GetValue()
	if !finite(value) || value < 0 {
		return errors.New("invalid outgoing byte counter")
	}

	p.metrics.bytes[series.key] = value
	return nil
}

func (p *metricsParser) addPacketLoss(series metricSeries, metric *dto.Metric) error {
	if series.direction != "outgoing" {

		return nil
	}
	if metric.Histogram == nil || metric.Histogram.SampleSum == nil || metric.Histogram.SampleCount == nil {
		return errors.New("incomplete packet loss histogram")
	}

	sum := metric.GetHistogram().GetSampleSum()
	if !finite(sum) || sum < 0 {
		return errors.New("invalid packet loss histogram")
	}

	// Сумма и число наблюдений остаются отдельными счётчиками для взвешенной дельты.
	p.metrics.loss["s"+series.key] = sum
	p.metrics.loss["c"+series.key] = float64(metric.GetHistogram().GetSampleCount())
	return nil
}

func (p *metricsParser) observeOutgoingPackets(series metricSeries, metric *dto.Metric) error {
	if series.packetType != "out" {

		return nil
	}
	if metric.Gauge == nil || !finite(metric.GetGauge().GetValue()) || metric.GetGauge().GetValue() < 0 {
		return errors.New("invalid node outgoing packet gauge")
	}

	// В v1.14.1 этот показатель появляется раньше ленивых рядов байтов.
	// Только явно измеренный ноль подтверждает отсутствие исходящего трафика.
	if p.packetGaugeSeen {
		return errors.New("ambiguous node outgoing packet gauge")
	}

	p.packetGaugeSeen = true
	p.zeroPackets = metric.GetGauge().GetValue() == 0
	return nil
}

func activityGauge(metric *dto.Metric) (float64, error) {
	if metric.Gauge == nil {
		return 0, errors.New("activity metric is not a gauge")
	}

	value := metric.GetGauge().GetValue()
	if !finite(value) || value < 0 || math.Trunc(value) != value {
		return 0, errors.New("invalid activity gauge")
	}

	return value, nil
}

func (p *metricsParser) setActivity(name string, sum float64) error {
	if !finite(sum) || sum >= math.Exp2(63) {
		return errors.New("activity gauge overflow")
	}

	value := int64(sum)
	switch name {
	case "livekit_room_total":
		p.metrics.rooms = &value
	case "livekit_participant_total":
		p.metrics.participants = &value
	case "livekit_track_published_total":
		p.metrics.tracks = &value
	}

	return nil
}
