package agent

import (
	"bufio"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type nicCounters struct{ rx, tx uint64 }

func parseNIC(reader io.Reader, iface string) (nicCounters, error) {
	scanner := bufio.NewScanner(reader)
	for scanner.Scan() {
		name, counters, ok := strings.Cut(scanner.Text(), ":")
		if !ok || strings.TrimSpace(name) != iface {
			continue
		}

		fields := strings.Fields(counters)
		if len(fields) != 16 {
			return nicCounters{}, errors.New("invalid interface counters")
		}

		rx, rxErr := strconv.ParseUint(fields[0], 10, 64)
		tx, txErr := strconv.ParseUint(fields[8], 10, 64)
		if rxErr != nil || txErr != nil {
			return nicCounters{}, errors.New("invalid interface byte counters")
		}

		return nicCounters{rx: rx, tx: tx}, nil
	}

	if err := scanner.Err(); err != nil {
		return nicCounters{}, err
	}

	return nicCounters{}, errors.New("interface not found")
}

func readNIC(iface string) (map[string]float64, error) {
	file, err := os.Open("/proc/net/dev")
	if err != nil {
		return nil, err
	}
	defer file.Close()

	counters, err := parseNIC(file, iface)
	if err != nil {
		return nil, err
	}

	index, err := os.ReadFile(filepath.Join("/sys/class/net", iface, "ifindex"))
	if err != nil {
		return nil, err
	}

	// Индекс отличает новый интерфейс с прежним именем от прежнего ряда счётчика.
	id, err := strconv.ParseUint(strings.TrimSpace(string(index)), 10, 64)
	if err != nil || id == 0 {
		return nil, errors.New("invalid interface identity")
	}

	return map[string]float64{iface + ":" + strconv.FormatUint(id, 10): float64(counters.tx)}, nil
}

type cpuCounters [8]uint64

func parseCPU(reader io.Reader) (cpuCounters, error) {
	var values cpuCounters
	scanner := bufio.NewScanner(reader)
	if !scanner.Scan() {
		return values, errors.New("missing CPU counters")
	}

	fields := strings.Fields(scanner.Text())
	if len(fields) < 5 || fields[0] != "cpu" {
		return values, errors.New("invalid CPU counters")
	}

	// guest и guest_nice уже входят в user/nice; повторно их не учитываем.
	for i := 0; i < len(values) && i+1 < len(fields); i++ {
		v, err := strconv.ParseUint(fields[i+1], 10, 64)
		if err != nil {
			return cpuCounters{}, errors.New("invalid CPU counter")
		}
		values[i] = v
	}

	return values, nil
}

type cpuSampler struct{ previous *cpuCounters }

func (s *cpuSampler) observe(current *cpuCounters) *float64 {
	previous := s.previous
	s.previous = current
	if previous == nil || current == nil {
		return nil
	}

	var total, idle float64
	for i, v := range current {
		if v < previous[i] {
			return nil
		}

		delta := float64(v - previous[i])
		total += delta
		if i == 3 || i == 4 {
			idle += delta
		}
	}

	if total == 0 {
		return nil
	}

	percent := 100 * (total - idle) / total
	return &percent
}

func readCPU() *cpuCounters {
	file, err := os.Open("/proc/stat")
	if err != nil {
		return nil
	}
	defer file.Close()

	values, err := parseCPU(file)
	if err != nil {
		return nil
	}

	return &values
}
