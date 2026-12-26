// Package recording связывает команды API, медиасессии Origin, журнал на
// локальном томе и последовательную публикацию результата записи.
package recording

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"dipl/recorder/internal/storage"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const maxRooms = 64

type service struct {
	url   string
	disk  spool
	store *storage.Store
	nc    *nats.Conn
	js    jetstream.JetStream
}

func Run(ctx context.Context, nc *nats.Conn, store *storage.Store, node, url, root string, limit int64) error {
	if !validID.MatchString(node) || limit <= 0 {
		return errors.New("неверный NODE_ID или размер буфера")
	}

	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	s := &service{url: url, nc: nc, js: js, store: store, disk: spool{root: root, limit: limit}}
	if err := s.disk.scan(); err != nil {
		return err
	}

	messages := make(chan *nats.Msg, 128)
	sub, err := nc.ChanSubscribe("recorder."+node+".cmd", messages)
	if err != nil {
		return err
	}
	defer sub.Unsubscribe()

	slog.Info("ожидаем команды записи", "node_id", node)
	var wg sync.WaitGroup
	defer wg.Wait()

	// Единый владелец таблицы исключает два писателя в один журнал.
	// При переполнении API повторит актуальную команду на следующем такте.
	jobs := make(map[string]*job)
	finished := make(chan string, maxRooms)
	for {
		select {
		case <-ctx.Done():
			return nil

		case meeting := <-finished:
			delete(jobs, meeting)

		case msg := <-messages:
			c, ok := parse(msg.Data, node, time.Now())
			if !ok {
				slog.Warn("отклонена некорректная или просроченная команда")
				continue
			}

			if current := jobs[c.Meeting]; current != nil {
				select {
				case current.commands <- c:
				default:
				}
				continue
			}
			if len(jobs) >= maxRooms {
				slog.Warn("нет свободных слотов записи")
				continue
			}

			jobCtx, cancel := context.WithCancelCause(ctx)
			j := &job{server: s, ctx: jobCtx, cancel: cancel, commands: make(chan command, 2)}
			jobs[c.Meeting] = j
			wg.Go(func() {
				j.run(c)
				finished <- c.Meeting
			})
		}
	}
}
