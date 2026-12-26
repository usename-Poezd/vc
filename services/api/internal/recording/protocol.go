// Package recording согласует SQL-состояние встречи с рекордером через Core NATS.
package recording

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"time"

	"dipl/api/internal/identifier"
)

const freshness = 10 * time.Second
const maxMessage = 16 * 1024

var errInvalid = errors.New("invalid recorder message")
var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// NewID создаёт UUID операции записи; тот же UUID рекордер использует как event_id.
func NewID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80

	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

type command struct {
	Version   int    `json:"version"`
	Meeting   string `json:"meeting_id"`
	Node      string `json:"node_id"`
	Recording string `json:"recording_id"`
	Scenario  string `json:"scenario"`
	Started   string `json:"started_at"`

	Action string `json:"action"`
	Issued string `json:"issued_at"`
	Token  string `json:"token,omitempty"`
	Ended  string `json:"ended_at,omitempty"`
}

type status struct {
	Version   int    `json:"version"`
	Meeting   string `json:"meeting_id"`
	Node      string `json:"node_id"`
	Recording string `json:"recording_id"`

	State    string  `json:"state"`
	Observed string  `json:"observed_at"`
	Sequence *uint64 `json:"stream_seq,omitempty"`
}

type recordedEvent struct {
	Version  int    `json:"version"`
	ID       string `json:"event_id"`
	Meeting  string `json:"meeting_id"`
	Occurred string `json:"occurred_at"`

	Type     string `json:"type"`
	Scenario string `json:"scenario"`
	Manifest string `json:"manifest_key"`
}

// Отклоняем также повторяющиеся ключи: иначе разные декодеры могут выбрать разные значения.
func decode(data []byte, target any, fields ...string) error {
	if len(data) == 0 || len(data) > maxMessage {
		return errInvalid
	}

	d := json.NewDecoder(bytes.NewReader(data))
	token, err := d.Token()
	if err != nil || token != json.Delim('{') {
		return errInvalid
	}

	keys := make(map[string]bool, len(fields))
	for _, field := range fields {
		keys[strings.TrimPrefix(field, "?")] = false
	}

	for d.More() {
		token, err := d.Token()
		if err != nil {
			return errInvalid
		}

		key, ok := token.(string)
		seen, known := keys[key]
		if !ok || !known || seen {
			return errInvalid
		}
		keys[key] = true

		var value json.RawMessage
		if err := d.Decode(&value); err != nil || bytes.Equal(value, []byte("null")) {
			return errInvalid
		}
	}
	if _, err := d.Token(); err != nil {
		return errInvalid
	}
	for _, field := range fields {
		if !strings.HasPrefix(field, "?") && !keys[field] {
			return errInvalid
		}
	}

	d = json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(target); err != nil {
		return errInvalid
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return errInvalid
	}

	return nil
}

func timestamp(value string) (time.Time, bool) {
	if !strings.HasSuffix(value, "Z") {
		return time.Time{}, false
	}

	t, err := time.Parse(time.RFC3339Nano, value)
	return t, err == nil
}

func parseStatus(data []byte, subject string, roles map[string]string, now time.Time) (status, error) {
	var s status
	if err := decode(data, &s, "version", "meeting_id", "node_id", "recording_id", "state", "observed_at", "?stream_seq"); err != nil {
		return s, err
	}

	observed, validTime := timestamp(s.Observed)
	validTime = validTime && !observed.After(now) && now.Sub(observed) < freshness
	if s.Version != 1 || !identifier.Valid(s.Meeting) || !identifier.Valid(s.Node) ||
		roles[s.Node] != "origin" || subject != "recorder."+s.Node+".status" ||
		!uuidPattern.MatchString(s.Recording) || !validTime {
		return s, errInvalid
	}

	switch s.State {
	case "recording", "finalizing", "failed":
		if s.Sequence != nil {
			return s, errInvalid
		}
	case "recorded":
		if s.Sequence == nil || *s.Sequence == 0 {
			return s, errInvalid
		}
	default:
		return s, errInvalid
	}

	return s, nil
}

func validateEvent(data []byte, s status, scenario string, ended time.Time, now time.Time) error {
	var event recordedEvent
	if err := decode(data, &event, "version", "event_id", "meeting_id", "occurred_at", "type", "scenario", "manifest_key"); err != nil {
		return err
	}

	occurred, ok := timestamp(event.Occurred)
	if !ok || occurred.Before(ended) || occurred.After(now) || event.Version != 1 ||
		event.Type != "meetings.recorded" || event.ID != s.Recording || event.Meeting != s.Meeting ||
		event.Scenario != scenario || event.Manifest != "recordings/"+s.Meeting+"/manifest.json" {
		return errInvalid
	}

	return nil
}
