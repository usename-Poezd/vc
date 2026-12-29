package control

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"dipl/bridge/internal/media"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
)

const (
	interval       = 2 * time.Second
	lease          = 5 * time.Second
	startupTimeout = 20 * time.Second
)

type relay func(context.Context, string, string, string, string, string, func(<-chan struct{})) error

type session struct {
	identity
	operation, parent, rootEpoch string
	state                        string
	cancel                       context.CancelFunc
	done                         chan struct{}
	work, live                   <-chan struct{}
	forget                       time.Time
}

type event struct {
	s     *session
	ready bool
	live  <-chan struct{}
}

func closed(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

func (s *session) alive() bool {
	return s.live != nil && !closed(s.live) && !closed(s.work)
}

// Только цикл run изменяет карту сессий и публикует статусы. Для пары
// meeting/Edge новая сессия ждёт выхода предыдущей, но не других комнат.
type controller struct {
	instance string
	sessions map[string]*session
	events   chan event
	relay    relay
	send     func(status)
}

func (b *controller) snapshot(s *session, now time.Time) status {
	state := s.state
	if state == "ready" && !s.alive() {
		state = "failed"
	}
	msg := status{identity: s.identity, Instance: b.instance, State: state, Observed: now.UTC()}
	switch state {
	case "ready":
		until := msg.Observed.Add(lease)
		msg.Until = &until
	case "failed":
		msg.Error = &failure{"relay_failed", "Соединение с медиасервером недоступно", true}
	}
	return msg
}

func (b *controller) report(s *session, now time.Time) {
	if s.state != "" { // stop подтверждаем только после закрытия обеих комнат
		b.send(b.snapshot(s, now))
	}
}

// Запрос с reply — проверка непосредственно перед выдачей зрительского JWT.
// Даже при действующем ready в KV новый процесс не должен открыть комнату
// по такой проверке или подтвердить ещё не поднятую трансляцию.
func (b *controller) probe(c command, now time.Time) (status, bool) {
	s := b.sessions[c.Meeting]
	if s == nil || s.state != "ready" || !s.alive() || c.Operation != "start" || s.identity != c.identity || s.parent != c.Parent || s.rootEpoch != c.rootEpoch {
		return status{}, false
	}
	return b.snapshot(s, now), true
}

func (b *controller) accept(ctx context.Context, c command, now time.Time) {
	var previous <-chan struct{}
	if old := b.sessions[c.Meeting]; old != nil {
		if old.Generation >= c.Generation || old.ID == c.ID {
			if old.identity == c.identity && old.operation == c.Operation && old.parent == c.Parent && old.rootEpoch == c.rootEpoch {
				b.report(old, now)
			}
			return
		}
		old.cancel()
		previous = old.done
	}
	work, cancel := context.WithCancel(ctx)
	s := &session{identity: c.identity, operation: c.Operation, parent: c.Parent, rootEpoch: c.rootEpoch, cancel: cancel, done: make(chan struct{}), work: work.Done()}
	b.sessions[c.Meeting] = s
	if c.Operation == "start" {
		s.state = "starting"
		b.report(s, now)
	}
	go func() {
		defer close(s.done)
		if previous != nil {
			<-previous
		}
		if work.Err() != nil {
			return
		}
		if c.Operation == "start" && time.Now().Before(c.Expires) {
			timer := time.AfterFunc(min(startupTimeout, time.Until(c.Expires)), cancel)
			// Ошибки сигналинга могут содержать JWT. Любое завершение
			// без stop означает утрату готовности, независимо от причины.
			_ = b.relay(work, c.Upstream.URL, c.Upstream.Token, c.Edge.URL, c.Edge.Token, b.instance, func(live <-chan struct{}) {
				if live != nil && !closed(live) && timer.Stop() {
					select {
					case b.events <- event{s: s, ready: true, live: live}:
					case <-work.Done():
					}
				}
			})
			timer.Stop()
		}
		select {
		case b.events <- event{s: s}:
		case <-ctx.Done():
		}
	}()
}

func (b *controller) update(e event, now time.Time) {
	s := e.s
	if b.sessions[s.Meeting] != s {
		return
	}
	if e.ready {
		s.live = e.live
		if !s.alive() {
			s.cancel()
			s.state = "failed"
		} else {
			s.state = "ready"
		}
	} else {
		s.cancel()
		s.state = "failed"
		if s.operation == "stop" {
			s.state = "stopped"
		}
		// Старые команды уже не смогут пройти проверку expires_at.
		s.forget = now.Add(maxLifetime)
	}
	b.report(s, now)
}

func (b *controller) tick(now time.Time) {
	for id, s := range b.sessions {
		if s.state == "ready" {
			b.report(s, now)
		} else if !s.forget.IsZero() && !now.Before(s.forget) {
			delete(b.sessions, id)
		}
	}
}

func (b *controller) shutdown() {
	for _, s := range b.sessions {
		s.cancel()
		if s.state == "ready" || s.state == "starting" {
			s.state = "failed"
			b.report(s, time.Now())
		}
	}
	for _, s := range b.sessions {
		<-s.done
	}
}

// Run не буферизует ready через разрыв NATS: после восстановления нужен
// новый снимок с действительным временем наблюдения.
func Run(ctx context.Context, nc *nats.Conn, node, endpoint string) error {
	if !validID.MatchString(node) || !validEndpoint(endpoint) {
		return errors.New("неверный Edge")
	}
	prefix := "bridge." + node
	commands := make(chan *nats.Msg, 128)
	sub, err := nc.ChanSubscribe(prefix+".cmd", commands)
	if err != nil {
		return err
	}
	defer sub.Unsubscribe()
	if err := nc.FlushTimeout(2 * time.Second); err != nil {
		return err
	}
	b := controller{
		instance: uuid.NewString(), sessions: make(map[string]*session), events: make(chan event, 128), relay: media.Run,
		send: func(s status) {
			data, _ := json.Marshal(s)
			if err := nc.Publish(prefix+".status", data); err != nil && nc.IsConnected() {
				slog.Warn("статус Bridge не доставлен")
			}
		},
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			b.shutdown()
			return nc.FlushTimeout(2 * time.Second)
		case m := <-commands:
			now := time.Now()
			c, ok := parse(m.Data, node, endpoint, now)
			if !ok {
				slog.Warn("отклонена некорректная или просроченная команда Bridge")
				continue
			}
			if m.Reply == "" {
				b.accept(ctx, c, now)
			} else if s, ok := b.probe(c, now); ok {
				data, _ := json.Marshal(s)
				if err := m.Respond(data); err != nil && nc.IsConnected() {
					slog.Warn("не удалось подтвердить готовность Bridge")
				}
			}
		case e := <-b.events:
			b.update(e, time.Now())
		case <-ticker.C:
			b.tick(time.Now())
		}
	}
}
