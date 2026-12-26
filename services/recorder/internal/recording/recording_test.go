package recording

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const startJSON = `{"version":1,"node_id":"origin-1","meeting_id":"m","recording_id":"46502985-3c9b-4004-86a8-2f85639f1db7","scenario":"lecture","action":"start","started_at":"2026-03-01T10:00:00Z","issued_at":"2026-03-01T10:00:01Z","token":"private-token"}`

var issued = time.Date(2026, 3, 1, 10, 0, 1, 0, time.UTC)

func TestCommands(t *testing.T) {
	stop := strings.Replace(startJSON, `"start"`, `"stop"`, 1)
	stop = strings.Replace(stop, `"token":"private-token"`, `"ended_at":"2026-03-01T10:00:01Z"`, 1)

	for _, tc := range []struct {
		name  string
		data  string
		age   time.Duration
		valid bool
	}{
		{"просроченная", startJSON, 10 * time.Second, false},
		{"из будущего", startJSON, -time.Nanosecond, false},
		{"последний момент", startJSON, 10*time.Second - time.Nanosecond, true},
		{"чужой Origin", strings.Replace(startJSON, "origin-1", "edge-1", 1), 0, false},
		{"путь вместо ID", strings.Replace(startJSON, `"m"`, `"../x"`, 1), 0, false},
		{"пустой JWT", strings.Replace(startJSON, "private-token", "", 1), 0, false},
		{"неоднозначный ID", strings.Replace(startJSON, `"meeting_id"`, `"meeting_id":"other","meeting_id"`, 1), 0, false},
		{"конец до начала", strings.Replace(stop, `"ended_at":"2026`, `"ended_at":"2025`, 1), 0, false},
		{"stop с JWT", strings.Replace(stop, `"ended_at"`, `"token":"private-token","ended_at"`, 1), 0, false},
		{"stop", stop, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, ok := parse([]byte(tc.data), "origin-1", issued.Add(tc.age)); ok != tc.valid {
				t.Fatalf("допустимость команды: %v", ok)
			}
		})
	}
}

func TestRestartKeepsReceiptNotCredential(t *testing.T) {
	c, ok := parse([]byte(startJSON), "origin-1", issued)
	if !ok {
		t.Fatal("не принят старт")
	}

	s := &service{disk: spool{root: t.TempDir()}}
	first := job{server: s}
	if err := first.load(c); err != nil {
		t.Fatal(err)
	}
	first.state.Seq = 17
	if err := first.save(); err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(filepath.Join(first.dir, "state.json"))
	if err != nil || bytes.Contains(data, []byte(c.Token)) {
		t.Fatal("журнал недоступен или содержит JWT")
	}

	second := job{server: s}
	if err := second.load(c); err != nil || second.state.Seq != 17 {
		t.Fatal("потеряно подтверждение JetStream")
	}
	c.ID = "03229b2e-f1ea-4933-b4c9-a4a6cf725d38"
	if second.load(c) == nil {
		t.Fatal("другая операция может перезаписать готовую встречу")
	}
}

func TestManifestRejectsPartialUploads(t *testing.T) {
	s := checkpoint{Started: issued, Stopped: issued.Add(time.Second)}
	data, err := s.manifest()
	if err != nil || !bytes.Contains(data, []byte(`"tracks":[]`)) {
		t.Fatal("пустой встрече нужен пустой массив дорожек")
	}

	part := &segment{Track: track{Offset: 1000}, Closed: true}
	s.Segments = []*segment{part}
	if _, err := s.manifest(); err == nil {
		t.Fatal("загрузка ещё не подтверждена")
	}

	part.Uploaded = true
	data, err = s.manifest()
	var m manifest
	if err != nil || json.Unmarshal(data, &m) != nil || len(m.Tracks) != 1 || m.Tracks[0].Offset != m.Duration {
		t.Fatal("неверная правая граница записи")
	}
	part.Track.Offset++
	if _, err := s.manifest(); err == nil {
		t.Fatal("сегмент за концом встречи")
	}
}
