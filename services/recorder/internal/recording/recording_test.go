package recording

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const startJSON = `{"version":2,"node_id":"origin-1","meeting_id":"m","recording_id":"46502985-3c9b-4004-86a8-2f85639f1db7","action":"start","started_at":"2026-03-01T10:00:00Z","issued_at":"2026-03-01T10:00:01Z","token":"private-token"}`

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
		{"start", startJSON, 0, true},
		{"старая версия", strings.Replace(startJSON, `"version":2`, `"version":1`, 1), 0, false},
		{"старый сценарий", strings.Replace(startJSON, `"version":2`, `"version":2,"scenario":"lecture"`, 1), 0, false},
		{"stop старой версии", strings.Replace(stop, `"version":2`, `"version":1`, 1), 0, false},
		{"stop со сценарием", strings.Replace(stop, `"version":2`, `"version":2,"scenario":"lecture"`, 1), 0, false},
		{"повтор версии", strings.Replace(startJSON, `"version":2`, `"version":2,"version":2`, 1), 0, false},
		{"неверный регистр", strings.Replace(startJSON, `"version"`, `"Version"`, 1), 0, false},
		{"null версия", strings.Replace(startJSON, `"version":2`, `"version":null`, 1), 0, false},
		{"нет версии", strings.Replace(startJSON, `"version":2,`, ``, 1), 0, false},
		{"два объекта", startJSON + `{}`, 0, false},
		{"лишнее поле", strings.Replace(startJSON, `"version":2`, `"version":2,"other":true`, 1), 0, false},
		{"неверный UUID", strings.Replace(startJSON, "46502985-3c9b-4004-86a8-2f85639f1db7", "bad", 1), 0, false},
		{"не UTC", strings.Replace(startJSON, "10:00:00Z", "10:00:00+00:00", 1), 0, false},
		{"начало после команды", strings.Replace(startJSON, "10:00:00Z", "10:00:02Z", 1), 0, false},
		{"start с концом", strings.Replace(startJSON, `"token"`, `"ended_at":"2026-03-01T10:00:01Z","token"`, 1), 0, false},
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
	if err != nil || bytes.Contains(data, []byte(c.Token)) || !bytes.Contains(data, []byte(`"version":2`)) ||
		bytes.Contains(data, []byte("scenario")) {
		t.Fatal("журнал недоступен, неверной версии или содержит JWT/сценарий")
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

func TestJournalRejectsLegacyAndCorruptStateWithoutOverwrite(t *testing.T) {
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
	first.state.PublishedAt = issued
	if err := first.save(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(first.dir, "state.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		data string
	}{
		{"legacy unversioned", strings.Replace(string(data), `"version":2,`, ``, 1)},
		{"legacy version", strings.Replace(string(data), `"version":2`, `"version":1`, 1)},
		{"future version", strings.Replace(string(data), `"version":2`, `"version":3`, 1)},
		{"legacy scenario", strings.Replace(string(data), `"version":2`, `"version":2,"scenario":"lecture"`, 1)},
		{"legacy exported scenario", strings.Replace(string(data), `"version":2`, `"version":2,"Scenario":"lecture"`, 1)},
		{"duplicate version", strings.Replace(string(data), `"version":2`, `"version":2,"version":2`, 1)},
		{"case folded version", strings.Replace(string(data), `"version":2`, `"Version":2`, 1)},
		{"case folded override", strings.Replace(string(data), `"version":2`, `"version":2,"VERSION":1`, 1)},
		{"null version", strings.Replace(string(data), `"version":2`, `"version":null`, 1)},
		{"string version", strings.Replace(string(data), `"version":2`, `"version":"2"`, 1)},
		{"missing receipt", strings.Replace(string(data), `"Seq":17,`, ``, 1)},
		{"null receipt", strings.Replace(string(data), `"Seq":17`, `"Seq":null`, 1)},
		{"truncated", string(data[:len(data)/2])},
		{"trailing object", string(data) + `{}`},
		{"null", `null`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(tc.data), 0600); err != nil {
				t.Fatal(err)
			}
			restarted := job{server: s}
			if err := restarted.load(c); err == nil {
				t.Fatal("некорректный журнал принят")
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(after, []byte(tc.data)) {
				t.Fatal("некорректный журнал перезаписан")
			}
		})
	}
}

func TestJournalRejectsMalformedSegmentsWithoutOverwrite(t *testing.T) {
	c, ok := parse([]byte(startJSON), "origin-1", issued)
	if !ok {
		t.Fatal("не принят старт")
	}
	s := &service{disk: spool{root: t.TempDir()}}
	first := job{server: s}
	if err := first.load(c); err != nil {
		t.Fatal(err)
	}
	first.state.Segments = []*segment{{
		Track: track{User: "speaker", Kind: "audio", Codec: "opus", Key: "recordings/m/raw/audio_a.ogg"},
		Closed: true, Uploaded: true,
	}}
	if err := first.save(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(first.dir, "state.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := (&job{server: s}).load(c); err != nil {
		t.Fatalf("допустимая незавершённая запись отклонена: %v", err)
	}
	parts, err := json.Marshal(first.state.Segments)
	if err != nil {
		t.Fatal(err)
	}
	trackData, err := json.Marshal(first.state.Segments[0].Track)
	if err != nil {
		t.Fatal(err)
	}
	segmentField := `"Segments":` + string(parts)

	for _, tc := range []struct {
		name string
		data string
	}{
		{"null segment", strings.Replace(string(data), segmentField, `"Segments":[null]`, 1)},
		{"empty segment", strings.Replace(string(data), segmentField, `"Segments":[{}]`, 1)},
		{"null track", strings.Replace(string(data), `"Track":`+string(trackData), `"Track":null`, 1)},
		{"array segment", strings.Replace(string(data), segmentField, `"Segments":[[]]`, 1)},
		{"string segment", strings.Replace(string(data), segmentField, `"Segments":["invalid"]`, 1)},
		{"object instead of array", strings.Replace(string(data), segmentField, `"Segments":{}`, 1)},
		{"null user", strings.Replace(string(data), `"user_id":"speaker"`, `"user_id":null`, 1)},
		{"negative offset", strings.Replace(string(data), `"offset_ms":0`, `"offset_ms":-1`, 1)},
		{"foreign key", strings.Replace(string(data), `"recordings/m/raw/audio_a.ogg"`, `"recordings/other/raw/audio_a.ogg"`, 1)},
		{"traversal key", strings.Replace(string(data), `"recordings/m/raw/audio_a.ogg"`, `"recordings/m/raw/../audio_a.ogg"`, 1)},
		{"unknown codec", strings.Replace(string(data), `"codec":"opus"`, `"codec":"vp9"`, 1)},
		{"unknown kind", strings.Replace(string(data), `"kind":"audio"`, `"kind":"other"`, 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(tc.data), 0600); err != nil {
				t.Fatal(err)
			}
			restarted := job{server: s}
			if err := restarted.load(c); err == nil {
				t.Fatal("некорректный сегмент принят")
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(after, []byte(tc.data)) {
				t.Fatal("некорректный журнал перезаписан")
			}
		})
	}
}

func TestRestartLeavesTerminalOutputsUntouched(t *testing.T) {
	c, ok := parse([]byte(startJSON), "origin-1", issued)
	if !ok {
		t.Fatal("не принят старт")
	}
	for _, state := range []string{"recorded", "failed"} {
		t.Run(state, func(t *testing.T) {
			// Нет хранилища и JetStream: терминальная операция не должна
			// ни захватывать медиа, ни загружать или публиковать результат.
			s := &service{disk: spool{root: t.TempDir()}}
			first := job{server: s}
			if err := first.load(c); err != nil {
				t.Fatal(err)
			}
			first.state.Stopped = issued
			if state == "recorded" {
				first.state.PublishedAt, first.state.Seq = issued, 17
			} else {
				first.state.Failed = true
			}
			if err := first.save(); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(first.dir, "state.json")
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				ctx, cancel := context.WithCancelCause(context.Background())
				restarted := job{server: s, ctx: ctx, cancel: cancel}
				restarted.run(c)
				after, err := os.ReadFile(path)
				if err != nil || !bytes.Equal(before, after) {
					t.Fatal("терминальный журнал изменился")
				}
			}
		})
	}
}

type publishedEvents struct {
	jetstream.JetStream
	publish func(context.Context, string, []byte, ...jetstream.PublishOpt) (*jetstream.PubAck, error)
}

func (p publishedEvents) Publish(ctx context.Context, subject string, data []byte, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	return p.publish(ctx, subject, data, opts...)
}

func TestRestartPreservesPublishedEventUntilReceipt(t *testing.T) {
	c, ok := parse([]byte(startJSON), "origin-1", issued)
	if !ok {
		t.Fatal("не принят старт")
	}
	s := &service{disk: spool{root: t.TempDir()}}
	first := job{server: s}
	if err := first.load(c); err != nil {
		t.Fatal(err)
	}
	first.state.Stopped, first.state.PublishedAt = issued, issued.Add(time.Second)
	if err := first.save(); err != nil {
		t.Fatal(err)
	}

	var previous []byte
	for attempt := range 2 {
		ctx, cancel := context.WithCancelCause(context.Background())
		restarted := job{server: s, ctx: ctx, cancel: cancel}
		if err := restarted.load(c); err != nil {
			t.Fatal(err)
		}
		s.js = publishedEvents{publish: func(_ context.Context, subject string, data []byte, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
			var e event
			if subject != "meetings.recorded" || json.Unmarshal(data, &e) != nil || e.Version != 2 ||
				e.ID != c.ID || e.Meeting != c.Meeting || !e.Occurred.Equal(first.state.PublishedAt) ||
				e.Key != "recordings/m/manifest.json" || bytes.Contains(data, []byte("scenario")) {
				t.Fatal("неверное событие записи")
			}
			if attempt == 0 {
				previous = append([]byte(nil), data...)
				cancel(context.Canceled)
				return nil, context.Canceled
			}
			if !bytes.Equal(previous, data) {
				t.Fatal("содержимое события изменилось после рестарта")
			}
			return &jetstream.PubAck{Stream: "MEETINGS", Sequence: 17}, nil
		}}
		err := restarted.finish()
		cancel(nil)
		if attempt == 0 && !errors.Is(err, context.Canceled) {
			t.Fatalf("потеря квитанции не сохранена: %v", err)
		}
		if attempt == 1 && (err != nil || restarted.state.Seq != 17) {
			t.Fatalf("квитанция не сохранена: %v", err)
		}
	}
	restarted := job{server: s}
	if err := restarted.load(c); err != nil || restarted.state.Seq != 17 ||
		!restarted.state.PublishedAt.Equal(first.state.PublishedAt) {
		t.Fatal("квитанция или время публикации потеряны")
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

	part.Uploaded, part.Closed = true, false
	if _, err := s.manifest(); err == nil {
		t.Fatal("незакрытая дорожка принята")
	}

	part.Closed = true
	data, err = s.manifest()
	var m manifest
	if err != nil || json.Unmarshal(data, &m) != nil || m.Version != 2 || bytes.Contains(data, []byte("scenario")) ||
		len(m.Tracks) != 1 || m.Tracks[0].Offset != m.Duration {
		t.Fatal("неверная правая граница записи")
	}
	part.Track.Offset++
	if _, err := s.manifest(); err == nil {
		t.Fatal("сегмент за концом встречи")
	}
}
