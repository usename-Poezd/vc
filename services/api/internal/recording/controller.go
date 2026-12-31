package recording

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"sync"
	"time"

	"dipl/api/internal/identifier"
	"dipl/api/internal/routing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
)

type stateStore interface {
	pending(context.Context) ([]desired, error)
	apply(context.Context, status, time.Time, func(context.Context, desired) error) error
}

type eventReader interface {
	GetMsg(string, uint64, ...nats.JSOpt) (*nats.RawStreamMsg, error)
}

// Controller повторяет желаемое SQL-состояние, не сохраняя JWT и команды в KV/JetStream.
// Потерянные команды и статусы восстанавливаются следующим обменом, в том числе после рестарта API.
type Controller struct {
	store     stateStore
	nc        *nats.Conn
	js        eventReader
	resources map[string]routing.Resource
	sign      func(node, meeting, recording string, now time.Time) (string, error)
	cancel    context.CancelFunc
	subs      []*nats.Subscription
	wg        sync.WaitGroup
	once      sync.Once
}

// New запускает Core-подписку и независимый секундный цикл согласования.
func New(parent context.Context, db *pgxpool.Pool, nc *nats.Conn, resources map[string]routing.Resource,
	sign func(node, meeting, recording string, now time.Time) (string, error)) (*Controller, error) {
	if db == nil || nc == nil || sign == nil || parent.Err() != nil {
		return nil, errInvalid
	}
	for id, resource := range resources {
		if !identifier.Valid(id) || resource.ID != id {
			return nil, errInvalid
		}
	}
	js, err := nc.JetStream()
	if err != nil {
		return nil, errors.New("cannot initialize recorder event verification")
	}

	ctx, cancel := context.WithCancel(parent)
	copied := make(map[string]routing.Resource, len(resources))
	for id, resource := range resources {
		copied[id] = resource
	}
	c := &Controller{store: sqlStore{db}, nc: nc, js: js, resources: copied, sign: sign, cancel: cancel}
	messages := make(chan *nats.Msg, 128)
	receive := func(msg *nats.Msg) {
		if len(msg.Data) > maxMessage {
			return
		}

		select {
		case messages <- msg:
		default:
			// Статусы повторяемы; не блокируем обработчики NATS при переполнении.
		}
	}

	// Подписываемся только на настроенные ресурсы с возможностью записи.
	for node, resource := range copied {
		if !resource.Recorder {
			continue
		}

		sub, err := nc.Subscribe("recorder."+node+".status", receive)
		if err != nil {
			c.Close()
			return nil, errors.New("cannot subscribe to recorder statuses")
		}
		c.subs = append(c.subs, sub)
	}

	c.wg.Add(2)
	go func() {
		defer c.wg.Done()
		c.sendLoop(ctx)
	}()
	go func() {
		defer c.wg.Done()
		c.statusLoop(ctx, messages)
	}()

	return c, nil
}

// Close останавливает работу с SQL до закрытия пула и соединения NATS.
func (c *Controller) Close() {
	c.once.Do(func() {
		c.cancel()
		for _, sub := range c.subs {
			_ = sub.Unsubscribe()
		}
		c.wg.Wait()
	})
}

func makeCommand(d desired, now time.Time, sign func(string, string, string, time.Time) (string, error)) (command, error) {
	cmd := command{Version: 2, Meeting: d.Meeting, Node: d.Node, Recording: d.Recording,
		Started: d.Started.UTC().Format(time.RFC3339Nano),
		Issued:  now.UTC().Format(time.RFC3339Nano)}

	switch d.Phase {
	case "live":
		cmd.Action = "start"
		token, err := sign(d.Node, d.Meeting, d.Recording, now)
		if err != nil {
			return command{}, err
		}
		cmd.Token = token
	case "ended":
		if d.Ended == nil {
			return command{}, errInvalid
		}

		cmd.Action = "stop"
		cmd.Ended = d.Ended.UTC().Format(time.RFC3339Nano)
	default:
		return command{}, errInvalid
	}

	return cmd, nil
}

func (c *Controller) sendLoop(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		if ctx.Err() != nil {
			return
		}
		if c.nc.IsConnected() {
			iteration, cancel := context.WithTimeout(ctx, 3*time.Second)
			if err := c.send(iteration); err != nil && ctx.Err() == nil {
				log.Print("recorder: cannot reconcile desired state")
			}
			cancel()
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *Controller) send(ctx context.Context) error {
	pending, err := c.store.pending(ctx)
	if err != nil {
		return err
	}

	for _, d := range pending {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !c.resources[d.Node].Recorder {
			continue
		}

		cmd, err := makeCommand(d, time.Now(), c.sign)
		if err != nil {
			return err
		}

		data, err := json.Marshal(cmd)
		if err != nil {
			return err
		}
		if err := c.nc.Publish("recorder."+d.Node+".cmd", data); err != nil {
			return err
		}
	}

	return nil
}

func (c *Controller) statusLoop(ctx context.Context, messages <-chan *nats.Msg) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-messages:
			now := time.Now().UTC()
			update, err := parseStatus(msg.Data, msg.Subject, c.resources, now)
			if err != nil {
				continue
			}

			iteration, cancel := context.WithTimeout(ctx, 3*time.Second)
			err = c.store.apply(iteration, update, now, func(ctx context.Context, d desired) error {
				return c.verify(ctx, update, d, now)
			})
			if err != nil && ctx.Err() == nil {
				log.Print("recorder: cannot apply status")
			}
			cancel()
		}
	}
}

func (c *Controller) verify(ctx context.Context, update status, d desired, now time.Time) error {
	if update.Sequence == nil || *update.Sequence == 0 || d.Ended == nil {
		return errInvalid
	}

	msg, err := c.js.GetMsg("MEETINGS", *update.Sequence, nats.Context(ctx))
	if err != nil {
		return err
	}
	if msg.Sequence != *update.Sequence || msg.Subject != "meetings.recorded" ||
		msg.Header.Get(nats.MsgIdHdr) != update.Recording {
		return errInvalid
	}

	return validateEvent(msg.Data, update, *d.Ended, now)
}
