package agent

import (
	"math"
	"time"
)

type counterPoint struct {
	at     time.Time
	values map[string]float64
}

// Смена состава рядов или сброс любого счётчика обнуляет общую базу:
// рост одного ряда не должен скрывать сброс другого.
type counterWindow struct {
	duration time.Duration
	points   []counterPoint
}

func (w *counterWindow) reset() { clear(w.points); w.points = w.points[:0] }

func (w *counterWindow) add(at time.Time, values map[string]float64) (map[string]float64, float64) {
	if len(values) == 0 {
		w.reset()
		return nil, 0
	}

	for _, v := range values {
		if !finite(v) || v < 0 {
			w.reset()
			return nil, 0
		}
	}

	if n := len(w.points); n > 0 {
		last := w.points[n-1]
		valid := at.After(last.at) && len(values) == len(last.values)

		for k, v := range values {
			old, ok := last.values[k]
			if !ok || v < old {
				valid = false
			}
		}

		if !valid {
			w.reset()
		}
	}

	w.points = append(w.points, counterPoint{at: at, values: values})

	// Сохраняем старейшую точку внутри окна: интервалы измерений могут плавать.
	cut := 0
	for cut < len(w.points)-1 && at.Sub(w.points[cut].at) > w.duration {
		cut++
	}
	if cut > 0 {
		copy(w.points, w.points[cut:])
		clear(w.points[len(w.points)-cut:])
		w.points = w.points[:len(w.points)-cut]
	}

	if len(w.points) < 2 {
		return nil, 0
	}

	first := w.points[0]
	return first.values, at.Sub(first.at).Seconds()
}

func uplink(w *counterWindow, at time.Time, values map[string]float64, capacity float64) (*float64, *float64) {
	baseline, seconds := w.add(at, values)
	if baseline == nil {
		return nil, nil
	}

	var bytes float64
	for key, v := range values {
		bytes += v - baseline[key]
	}

	used := bytes / seconds * 8 / 1_000_000
	if !finite(used) {
		return nil, nil
	}

	avail := math.Max(0, capacity-used)
	return &used, &avail
}

func packetLoss(w *counterWindow, at time.Time, values map[string]float64) *float64 {
	baseline, _ := w.add(at, values)
	if baseline == nil {
		return nil
	}

	var sum, count float64
	for key, value := range values {
		delta := value - baseline[key]
		if key[0] == 's' {
			sum += delta
		} else {
			count += delta
		}
	}

	if count == 0 {
		return nil
	}

	loss := sum / count
	if !finite(loss) || loss < 0 || loss > 100 {
		return nil
	}

	return &loss
}
