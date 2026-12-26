package recording

import (
	"bytes"
	"encoding/json"
	"io"
	"regexp"
	"time"

	"github.com/google/uuid"
)

const lease = 10 * time.Second

var validID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

type identity struct {
	Meeting string `json:"meeting_id"`
	Node    string `json:"node_id"`
	ID      string `json:"recording_id"`
}

type command struct {
	identity
	Version  int       `json:"version"`
	Action   string    `json:"action"`
	Scenario string    `json:"scenario"`
	Started  time.Time `json:"started_at"`
	Issued   time.Time `json:"issued_at"`

	Token string    `json:"token,omitempty"`
	Ended time.Time `json:"ended_at,omitempty"`
}

type status struct {
	identity
	Version  int       `json:"version"`
	State    string    `json:"state"`
	Observed time.Time `json:"observed_at"`
	Seq      uint64    `json:"stream_seq,omitempty"`
}

type event struct {
	Version  int       `json:"version"`
	Type     string    `json:"type"`
	ID       string    `json:"event_id"`
	Meeting  string    `json:"meeting_id"`
	Scenario string    `json:"scenario"`
	Occurred time.Time `json:"occurred_at"`
	Key      string    `json:"manifest_key"`
}

type manifest struct {
	Meeting  string    `json:"meeting_id"`
	Scenario string    `json:"scenario"`
	Started  time.Time `json:"started_at"`
	Duration int64     `json:"duration_ms"`
	Tracks   []track   `json:"tracks"`
}

type track struct {
	User   string `json:"user_id"`
	Name   string `json:"display_name,omitempty"`
	Kind   string `json:"kind"`
	Codec  string `json:"codec"`
	Key    string `json:"s3_key"`
	Offset int64  `json:"offset_ms"`
}

// Core не гарантирует доставку. Проверяем срок и при разборе, и перед
// присоединением к комнате: команда могла ждать завершения старой сессии.
func parse(data []byte, node string, now time.Time) (command, bool) {
	var c command
	if len(data) > 16<<10 {
		return c, false
	}

	// Не допускаем неоднозначную комнату или команду: обычный Unmarshal
	// разрешает дубликаты ключей и сопоставляет имена без учёта регистра.
	d := json.NewDecoder(bytes.NewReader(data))
	tok, err := d.Token()
	if err != nil || tok != json.Delim('{') {
		return c, false
	}

	fields := map[string]any{
		"version": &c.Version, "meeting_id": &c.Meeting, "recording_id": &c.ID,
		"node_id": &c.Node, "issued_at": &c.Issued, "started_at": &c.Started,
		"scenario": &c.Scenario, "action": &c.Action, "token": &c.Token, "ended_at": &c.Ended,
	}
	for d.More() {
		key, err := d.Token()
		name, ok := key.(string)
		if err != nil || !ok || fields[name] == nil || d.Decode(fields[name]) != nil {
			return c, false
		}
		delete(fields, name)
	}
	if _, err := d.Token(); err != nil || len(fields) != 1 || d.Decode(new(any)) != io.EOF {
		return c, false
	}

	id, err := uuid.Parse(c.ID)
	if err != nil || id.String() != c.ID || c.Version != 1 || c.Node != node || !validID.MatchString(c.Meeting) {
		return c, false
	}
	if c.Scenario != "lecture" && c.Scenario != "hr_interview" {
		return c, false
	}

	if !utc(c.Started) || !utc(c.Issued) || c.Started.After(c.Issued) || !c.fresh(now) {
		return c, false
	}

	switch c.Action {
	case "start":
		return c, c.Token != "" && fields["ended_at"] != nil

	case "stop":
		return c, fields["token"] != nil && utc(c.Ended) && !c.Ended.Before(c.Started) && !c.Ended.After(c.Issued)
	}
	return c, false
}

func utc(t time.Time) bool {
	return !t.IsZero() && t.Location() == time.UTC
}

func (c command) fresh(now time.Time) bool {
	age := now.Sub(c.Issued)
	return age >= 0 && age < lease
}
