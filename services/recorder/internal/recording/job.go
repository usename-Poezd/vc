package recording

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"dipl/recorder/internal/capture"
)

type job struct {
	server   *service
	ctx      context.Context
	cancel   context.CancelCauseFunc
	commands chan command

	// Журнал общий у владельца встречи, обработчиков RTP и загрузчиков.
	// Сетевые запросы и ожидание остальных дорожек выполняются вне mu.
	mu      sync.Mutex
	dir     string
	state   checkpoint
	uploads sync.WaitGroup
}

func (j *job) run(c command) {
	defer j.cancel(nil)
	if err := j.load(c); err != nil {
		slog.Error("не удалось открыть журнал записи", "meeting_id", c.Meeting)
		return
	}

	if j.state.Seq != 0 {
		j.notify("recorded")
		return
	}
	if j.state.Failed {
		j.notify("failed")
		return
	}

	err := j.record(c)
	if err != nil {
		j.cancel(err)
	}
	// Новые обработчики больше не запускаются. При SIGTERM оставляем
	// закрытые исходники и UploadId для повтора по команде от API.
	if err == nil {
		err = j.finalize()
	} else {
		j.uploads.Wait()
	}
	if err == nil || errors.Is(err, context.Canceled) {
		return
	}

	slog.Error("запись не завершена", "meeting_id", c.Meeting)
	if !j.state.PublishedAt.IsZero() {
		// Публикация могла дойти до брокера, даже если локальная запись
		// PubAck сорвалась. Не объявляем противоположный терминальный исход.
		return
	}

	j.state.Failed = true
	if j.save() != nil {
		return
	}
	j.notify("failed")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, s := range j.state.Segments {
		if s.UploadID != "" && j.abort(ctx, s) != nil {
			slog.Warn("не удалось отменить multipart", "meeting_id", c.Meeting)
		}
		if j.server.disk.remove(j.path(s)) != nil {
			slog.Warn("не удалось освободить буфер", "meeting_id", c.Meeting)
		}
	}
}

// При долгом отказе хранилища повторяем finalizing по запросу API.
// Перед публикацией recorded прекращаем даже повторные промежуточные статусы.
func (j *job) finalize() error {
	uploaded := make(chan struct{})
	go func() {
		j.uploads.Wait()
		close(uploaded)
	}()

	for {
		select {
		case c := <-j.commands:
			if j.matches(c) && c.fresh(time.Now()) {
				j.notify("finalizing")
			}

		case <-uploaded:
			if err := context.Cause(j.ctx); err != nil {
				return err
			}
			return j.finish()
		}
	}
}

func (j *job) record(c command) error {
	for _, s := range j.state.Segments {
		if !s.Closed {
			return errors.New("авария при записи дорожки")
		}
		if s.Uploaded {
			if err := j.server.disk.remove(j.path(s)); err != nil {
				return err
			}
			continue
		}

		closed := make(chan struct{})
		close(closed)
		j.upload(s, closed)
	}

	if j.state.Stopped.IsZero() {
		if err := j.listen(c); err != nil {
			return err
		}
	}
	j.notify("finalizing")
	return nil
}

// Нулевое значение отключает обе ветви select. Предыдущий читатель
// обязательно заканчивает запись до следующего подключения к комнате.
type attempt struct {
	cancel    context.CancelFunc
	connected <-chan struct{}
	done      <-chan error
	active    bool
}

func (j *job) connect(token string) attempt {
	ctx, cancel := context.WithCancel(j.ctx)
	ready := make(chan struct{}, 1)
	done := make(chan error, 1)

	go func() {
		done <- capture.Run(ctx, j.server.url, token, j.open, func() {
			select {
			case ready <- struct{}{}:
			default:
			}
		})
	}()

	return attempt{cancel: cancel, connected: ready, done: done}
}

func (a *attempt) leave() error {
	if a.done == nil {
		return nil
	}

	a.cancel()
	err := <-a.done
	*a = attempt{}

	if errors.Is(err, capture.ErrDisconnected) {
		return nil
	}
	return err
}

func (j *job) stop(ended time.Time) error {
	j.mu.Lock()
	defer j.mu.Unlock()

	if !j.state.Connected {
		return errors.New("не было подтверждённого подключения")
	}

	j.state.Stopped = maxTime(ended, time.Now().UTC())
	return j.save()
}

// Один владелец меняет желаемое состояние комнаты. Отсутствие свежего
// start останавливает захват, но не закрывает встречу и не выпускает событие.
func (j *job) listen(c command) error {
	var session attempt
	var expires <-chan time.Time
	var lastStart time.Time

	for {
		if c.Action == "stop" {
			if err := session.leave(); err != nil {
				return err
			}
			return j.stop(c.Ended)
		}

		if c.fresh(time.Now()) {
			if !c.Issued.Before(lastStart) {
				lastStart = c.Issued
				expires = time.After(time.Until(lastStart.Add(lease)))
				if session.done == nil {
					session = j.connect(c.Token)
				}
			}

			if session.active {
				j.notify("recording")
			}
		}
		c = command{}

		select {
		case <-j.ctx.Done():
			if err := session.leave(); err != nil {
				return err
			}
			return context.Cause(j.ctx)

		case next := <-j.commands:
			if j.matches(next) && next.fresh(time.Now()) {
				c = next
			}

		case <-expires:
			if err := session.leave(); err != nil {
				return err
			}

		case <-session.connected:
			j.mu.Lock()
			j.state.Connected = true
			err := j.save()
			j.mu.Unlock()
			if err != nil {
				_ = session.leave()
				return err
			}

			session.active = true
			j.notify("recording")

		case err := <-session.done:
			session.cancel()
			session = attempt{}
			if err != nil && !errors.Is(err, capture.ErrDisconnected) {
				return err
			}
			slog.Warn("ожидаем новый токен подключения", "meeting_id", j.state.Meeting)
		}
	}
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
