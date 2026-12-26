package recording

import (
	"encoding/json"
	"errors"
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
	Scenario  string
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
		j.state = checkpoint{identity: c.identity, Scenario: c.Scenario, Started: c.Started}
		return j.save()
	}
	if err != nil {
		return err
	}

	if err := json.Unmarshal(data, &j.state); err != nil {
		return err
	}
	if !j.matches(c) {
		return errors.New("команда не соответствует журналу")
	}
	return nil
}

func (j *job) matches(c command) bool {
	return c.identity == j.state.identity && c.Scenario == j.state.Scenario && c.Started.Equal(j.state.Started)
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
