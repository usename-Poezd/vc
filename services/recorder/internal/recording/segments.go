package recording

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"dipl/recorder/internal/storage"
)

const maxSegments = 4096

type output struct {
	job     *job
	segment *segment
	file    *os.File
	closed  chan struct{}
}

func (j *job) path(s *segment) string {
	return filepath.Join(j.dir, filepath.Base(s.Track.Key))
}

func (j *job) open(user, name, kind string, first time.Time) (io.WriteCloser, error) {
	if !validID.MatchString(user) {
		return nil, errors.New("неверный ID участника")
	}

	t := track{User: user, Kind: kind, Offset: max(0, first.Sub(j.state.Started).Milliseconds())}
	var ext string
	switch kind {
	case "audio":
		t.Codec, ext = "opus", ".ogg"
		if name == "" || utf8.RuneCountInString(name) > 256 {
			name = user
		}
		t.Name = name

	case "video_screen", "video_camera":
		t.Codec, ext = "vp9", ".ivf"

	default:
		return nil, errors.New("неизвестный источник")
	}
	t.Key = "recordings/" + j.state.Meeting + "/raw/" + kind + "_" + rand.Text() + ext

	j.mu.Lock()
	defer j.mu.Unlock()

	if len(j.state.Segments) >= maxSegments {
		return nil, errors.New("превышено число сегментов")
	}

	// До первой записи фиксируем незакрытый сегмент. После аварии не
	// считаем обрезанный контейнер полноценной дорожкой даже при наличии S3.
	s := &segment{Track: t}
	j.state.Segments = append(j.state.Segments, s)
	if err := j.save(); err != nil {
		return nil, err
	}

	f, err := os.OpenFile(j.path(s), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}

	w := &output{job: j, segment: s, file: f, closed: make(chan struct{})}
	j.upload(s, w.closed)
	return w, nil
}

func (w *output) Write(p []byte) (int, error) {
	disk := &w.job.server.disk
	if disk.used.Add(int64(len(p))) > disk.limit {
		disk.used.Add(-int64(len(p)))
		return 0, errors.New("превышена квота исходников")
	}

	n, err := w.file.Write(p)
	disk.used.Add(int64(n - len(p)))
	return n, err
}

func (w *output) Close() error {
	if err := errors.Join(w.file.Sync(), w.file.Close()); err != nil {
		return err
	}

	w.job.mu.Lock()
	defer w.job.mu.Unlock()

	w.segment.Closed = true
	if err := w.job.save(); err != nil {
		return err
	}
	close(w.closed)
	return nil
}

// Загрузка не задерживает чтение RTP. При временной недоступности
// RustFS запись продолжается на диск в пределах общей квоты.
func (j *job) upload(s *segment, closed <-chan struct{}) {
	j.uploads.Go(func() {
		err := j.retry("raw", func() error {
			if s.UploadID != "" {
				if err := j.abort(j.ctx, s); err != nil {
					return err
				}
			}

			key := strings.TrimPrefix(s.Track.Key, "recordings/")
			return j.server.store.Upload(j.ctx, j.path(s), key, closed, func(id string) error {
				j.mu.Lock()
				defer j.mu.Unlock()
				s.UploadID = id
				return j.save()
			})
		})
		if err != nil {
			j.cancel(err)
			return
		}

		j.mu.Lock()
		s.Uploaded, s.UploadID = true, ""
		err = j.save()
		j.mu.Unlock()

		if err != nil {
			j.cancel(err)
			return
		}
		if err := j.server.disk.remove(j.path(s)); err != nil {
			j.cancel(err)
		}
	})
}

func (j *job) abort(ctx context.Context, s *segment) error {
	return j.server.store.Abort(ctx, strings.TrimPrefix(s.Track.Key, "recordings/"), s.UploadID)
}

func (j *job) retry(stage string, send func() error) error {
	for delay := time.Second; j.ctx.Err() == nil; delay = min(30*time.Second, delay*2) {
		err := send()
		if err == nil || storage.Permanent(err) {
			return err
		}

		slog.Warn("нет подтверждения, повторим операцию", "meeting_id", j.state.Meeting, "stage", stage, "delay", delay)
		select {
		case <-j.ctx.Done():
		case <-time.After(delay):
		}
	}
	return context.Cause(j.ctx)
}
