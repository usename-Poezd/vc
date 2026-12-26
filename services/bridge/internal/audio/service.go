// Package audio обслуживает персональные Opus-подписки на локальной SFU.
package audio

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"regexp"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"github.com/golang-jwt/jwt/v5"
	"github.com/livekit/protocol/logger"
	lk "github.com/livekit/server-sdk-go/v2"
	"github.com/nats-io/nats.go"
)

var id = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

type command struct {
	Version int       `json:"version"`
	Node    string    `json:"node_id"`
	Meeting string    `json:"meeting_id"`
	User    string    `json:"user_id"`
	Issued  time.Time `json:"issued_at"`
	Expires time.Time `json:"expires_at"`
	Source  string    `json:"source_token"`
	Slots   string    `json:"slot_token"`
}

// Подпись проверяет сама SFU. Не принимаем от API произвольный endpoint,
// идентификатор получателя или права, не соответствующие назначению токена.
func permits(raw, subject, room string, publish bool, c command) bool {
	claims := jwt.MapClaims{}
	token, _, err := jwt.NewParser().ParseUnverified(raw, claims)
	if err != nil || token.Method != jwt.SigningMethodHS256 || claims["sub"] != subject {
		return false
	}
	exp, err := claims.GetExpirationTime()
	if err != nil || exp == nil || !exp.Time.Equal(c.Issued.Add(time.Minute)) {
		return false
	}
	nbf, err := claims.GetNotBefore()
	if err != nil || nbf == nil || !nbf.Time.Equal(c.Issued) {
		return false
	}
	v, ok := claims["video"].(map[string]any)
	return ok && v["roomJoin"] == true && v["room"] == room && v["canPublish"] == publish && v["canPublishData"] == publish && v["canSubscribe"] == !publish && v["hidden"] == !publish
}

func parse(data []byte, node string, now time.Time) (command, bool) {
	var c command
	if len(data) > 32<<10 {
		return c, false
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if d.Decode(&c) != nil || d.Decode(new(any)) != io.EOF || c.Version != 1 || c.Node != node ||
		!id.MatchString(c.Meeting) || !id.MatchString(c.User) ||
		c.Issued.Location() != time.UTC || c.Expires.Location() != time.UTC ||
		c.Issued.After(now) || !c.Expires.After(now) || c.Expires.Sub(c.Issued) != 15*time.Second {
		return c, false
	}
	return c, permits(c.Source, "audio:source", c.Meeting, false, c) && permits(c.Slots, "audio:slots", "audio:"+c.Meeting+":"+c.User, true, c)
}

type lease struct {
	token   string
	expires time.Time
}

// Один владелец обновляет таблицу. Подключение SDK никогда не блокирует
// продление соседней подписки; просроченный выход исключается и при рассылке.
type conference struct {
	ctx    context.Context
	cancel context.CancelFunc
	fan    *fanout
	source chan lease
	users  map[string]*listener
}

func Run(ctx context.Context, nc *nats.Conn, node, endpoint string) error {
	u, err := url.Parse(endpoint)
	if !id.MatchString(node) || err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "ws" && u.Scheme != "wss") {
		return errors.New("invalid audio endpoint")
	}
	lk.SetLogger(logger.LogRLogger(logr.Discard()))
	incoming := make(chan *nats.Msg, 1024)
	sub, err := nc.ChanSubscribe("audio."+node+".cmd", incoming)
	if err != nil {
		return err
	}
	defer sub.Unsubscribe()
	if err := nc.FlushTimeout(2 * time.Second); err != nil {
		return err
	}
	var workers sync.WaitGroup
	rooms := make(map[string]*conference)
	defer func() {
		for _, r := range rooms {
			r.cancel()
		}
		workers.Wait()
	}()
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case msg := <-incoming:
			c, ok := parse(msg.Data, node, time.Now())
			if !ok {
				continue
			}
			r := rooms[c.Meeting]
			if r == nil {
				work, cancel := context.WithCancel(ctx)
				r = &conference{work, cancel, newFanout(), make(chan lease, 1), make(map[string]*listener)}
				rooms[c.Meeting] = r
				levels := levelBus{nc: nc, node: node, meeting: c.Meeting}
				workers.Go(func() { r.fan.run(work, endpoint, r.source, levels) })
			}
			l := r.users[c.User]
			if l == nil {
				work, cancel := context.WithCancel(r.ctx)
				l = &listener{cancel: cancel, renew: make(chan lease, 1)}
				r.users[c.User] = l
				workers.Go(func() { l.run(work, endpoint, c.User, r.fan) })
			}
			if !c.Expires.After(l.until) {
				continue
			}
			l.until = c.Expires
			replace(r.source, lease{c.Source, c.Expires})
			replace(l.renew, lease{c.Slots, c.Expires})
		case now := <-tick.C:
			for key, r := range rooms {
				for user, l := range r.users {
					if !now.Before(l.until) {
						l.cancel()
						delete(r.users, user)
					}
				}
				if len(r.users) == 0 {
					r.cancel()
					delete(rooms, key)
				}
			}
		}
	}
}

// Канал на одно последнее значение, один писатель. Не накапливаем старые JWT.
func replace(ch chan lease, v lease) {
	select {
	case <-ch:
	default:
	}
	ch <- v
}
