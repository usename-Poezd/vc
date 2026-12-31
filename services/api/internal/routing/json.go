package routing

import (
	"bytes"
	"encoding/json"
	"io"
)

// decode отклоняет неизвестные и пропущенные поля, повторные ключи и лишний JSON.
// Отсутствие nullable-метрики нельзя подменять её нулевым значением.
func decode(data []byte, target any, required ...string) error {
	if err := uniqueJSON(data); err != nil {
		return errUnavailable
	}

	var fields map[string]json.RawMessage
	if json.Unmarshal(data, &fields) != nil || fields == nil {
		return errUnavailable
	}

	for _, key := range required {
		if _, ok := fields[key]; !ok {
			return errUnavailable
		}
	}

	for key, value := range fields {
		if string(value) == "null" && !nullableMetric(key) {
			return errUnavailable
		}
	}

	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if d.Decode(target) != nil {
		return errUnavailable
	}

	return nil
}

func nullableMetric(key string) bool {
	switch key {
	case "sfu_started_at", "uplink_used_mbps", "uplink_avail_mbps", "active_rooms", "active_participants", "published_tracks", "packet_loss_percent", "cpu_percent":
		return true
	}

	return false
}

// Обычный Unmarshal оставляет последнее значение ключа, поэтому ищем повторы на любой глубине.
func uniqueJSON(data []byte) error {
	d := json.NewDecoder(bytes.NewReader(data))

	var value func() error
	value = func() error {
		token, err := d.Token()
		if err != nil {
			return err
		}

		delimiter, ok := token.(json.Delim)
		if !ok {
			return nil
		}

		switch delimiter {
		case '{':
			seen := make(map[string]bool)
			for d.More() {
				token, err := d.Token()
				if err != nil {
					return err
				}

				key, ok := token.(string)
				if !ok || seen[key] {
					return errUnavailable
				}
				seen[key] = true

				if err := value(); err != nil {
					return err
				}
			}

		case '[':
			for d.More() {
				if err := value(); err != nil {
					return err
				}
			}

		default:
			return errUnavailable
		}

		_, err = d.Token()
		return err
	}

	if err := value(); err != nil {
		return err
	}
	if _, err := d.Token(); err != io.EOF {
		return errUnavailable
	}

	return nil
}
