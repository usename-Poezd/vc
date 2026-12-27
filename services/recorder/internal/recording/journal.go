package recording

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
)

// На диске только данные для возобновления. В частности, команда целиком
// сюда не попадает: очередной короткоживущий JWT всегда приходит от API.
type checkpoint struct {
	identity
	Version   int       `json:"version"`
	Started   time.Time
	Connected bool
	Segments  []*segment

	Stopped     time.Time
	PublishedAt time.Time
	Seq         uint64
	Failed      bool
}

type segment struct {
	Track    track
	Closed   bool
	UploadID string
	Uploaded bool
}

// Общая квота на несданные исходники, включая оставшиеся после рестарта.
type spool struct {
	root  string
	limit int64
	used  atomic.Int64
}

func (s *spool) scan() error {
	return filepath.WalkDir(s.root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if strings.HasSuffix(path, ".ogg") || strings.HasSuffix(path, ".ivf") {
			info, err := entry.Info()
			if err != nil {
				return err
			}
			s.used.Add(info.Size())
		}
		return nil
	})
}

func (s *spool) remove(path string) error {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}

	if err := os.Remove(path); err != nil {
		return err
	}
	s.used.Add(-info.Size())
	return nil
}

func (j *job) load(c command) error {
	j.dir = filepath.Join(j.server.disk.root, c.Meeting)
	if err := os.MkdirAll(j.dir, 0700); err != nil {
		return err
	}

	data, err := os.ReadFile(filepath.Join(j.dir, "state.json"))
	if errors.Is(err, os.ErrNotExist) {
		j.state = checkpoint{identity: c.identity, Version: 2, Started: c.Started}
		return j.save()
	}
	if err != nil {
		return err
	}

	// Проверяем точный ключ и версию до сопоставления команды: старый
	// журнал, в том числе с уже опубликованным событием, не конвертируем.
	d := json.NewDecoder(bytes.NewReader(data))
	token, err := d.Token()
	if err != nil || token != json.Delim('{') {
		return errors.New("неверный журнал записи")
	}
	seen := map[string]bool{
		"version": false, "meeting_id": false, "node_id": false, "recording_id": false,
		"Started": false, "Connected": false, "Segments": false, "Stopped": false,
		"PublishedAt": false, "Seq": false, "Failed": false,
	}
	for d.More() {
		token, err := d.Token()
		key, ok := token.(string)
		duplicate, known := seen[key]
		if err != nil || !ok || !known || duplicate {
			return errors.New("неверный журнал записи")
		}
		seen[key] = true
		var value json.RawMessage
		if err := d.Decode(&value); err != nil {
			return err
		}
		if key != "Segments" && bytes.Equal(value, []byte("null")) {
			return errors.New("пустое поле журнала записи")
		}
		if key == "version" {
			var version int
			if json.Unmarshal(value, &version) != nil || version != 2 {
				return errors.New("неподдерживаемая версия журнала записи")
			}
		}
	}
	if _, err := d.Token(); err != nil {
		return err
	}
	for _, present := range seen {
		if !present {
			return errors.New("неполный журнал записи")
		}
	}
	d = json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(&j.state); err != nil {
		return err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return errors.New("лишние данные журнала записи")
	}
	if !j.matches(c) {
		return errors.New("команда не соответствует журналу")
	}
	if len(j.state.Segments) > maxSegments {
		return errors.New("слишком много сегментов в журнале записи")
	}
	prefix := "recordings/" + j.state.Meeting + "/raw/"
	for _, part := range j.state.Segments {
		if part == nil {
			return errors.New("пустой сегмент в журнале записи")
		}
		t := part.Track
		name, ok := strings.CutPrefix(t.Key, prefix)
		if !validID.MatchString(t.User) || t.Offset < 0 || !ok ||
			name == "" || name == "." || name == ".." || filepath.Base(name) != name {
			return errors.New("неверная дорожка в журнале записи")
		}
		if !((t.Kind == "audio" && t.Codec == "opus") ||
			((t.Kind == "video_screen" || t.Kind == "video_camera") && t.Codec == "vp9")) {
			return errors.New("неверный формат дорожки в журнале записи")
		}
	}
	return nil
}

func (j *job) matches(c command) bool {
	return c.identity == j.state.identity && c.Started.Equal(j.state.Started)
}

// Под j.mu либо до запуска/после ожидания всех обработчиков. Сначала
// синхронизируем содержимое, затем заменяем журнал и закрепляем rename.
func (j *job) save() error {
	path := filepath.Join(j.dir, "state.json")
	f, err := os.OpenFile(path+".tmp", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}

	err = json.NewEncoder(f).Encode(&j.state)
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}

	if err := os.Rename(path+".tmp", path); err != nil {
		return err
	}
	d, err := os.Open(j.dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
