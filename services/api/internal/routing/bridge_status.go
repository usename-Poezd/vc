package routing

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func statusKey(meeting, node string) string { return meeting + "/" + node }

func (r *Router) edgeReady(meeting string, e edge, now time.Time) bool {
	if e.State != "ready" {
		return false
	}

	s, exists := r.statuses[statusKey(meeting, e.Node)]
	if !exists || s.epoch != r.epoch || s.State != "ready" {
		return false
	}

	if s.Generation != e.Generation || s.Command != e.Command || s.Instance != e.Instance {
		return false
	}
	if s.Observed != e.Observed || s.Until != e.Until {
		return false
	}

	observed, ok := timestamp(s.Observed)
	until, untilOK := timestamp(s.Until)
	return ok && untilOK && !observed.After(now) && now.Sub(observed) < freshness && until.After(now)
}

// applyStatus изменяет только существующее ребро маршрута через CAS.
// Помимо сохранённого ready нужно подтверждение текущего процесса и соединения:
// после перезапуска API или переподключения NATS старым подтверждениям не доверяем.
func (r *Router) applyStatus(ctx context.Context, s bridgeStatus, epoch uint64) error {
	observed, _ := timestamp(s.Observed)
	r.invalidateConfirmation(&s, epoch, observed)

	for range casAttempts {
		if ctx.Err() != nil || r.ctx.Err() != nil || !r.connected() || epoch != r.reconnects() {
			return errUnavailable
		}

		entry, err := r.routes.Get(ctx, "rooms."+s.Meeting)
		if err != nil {
			return errUnavailable
		}

		v, err := parseRoute(entry.Value(), s.Meeting, r.resources)
		if err != nil {
			return errUnavailable
		}

		e, err := statusEdge(&v, &s, observed)
		if err != nil {
			return errUnavailable
		}
		if !r.confirmStatus(&s, epoch, observed) {
			return errUnavailable
		}

		e.State = s.State
		e.Instance = s.Instance
		e.Observed = s.Observed
		e.Until = s.Until
		v.Updated = r.now().UTC().Format(time.RFC3339Nano)

		data, err := json.Marshal(v)
		if err != nil {
			return errUnavailable
		}

		_, err = r.routes.Update(ctx, "rooms."+s.Meeting, data, entry.Revision())
		if err == nil {
			return nil
		}
		if !errors.Is(err, jetstream.ErrKeyExists) {
			return errUnavailable
		}
	}

	return errUnavailable
}

func (r *Router) invalidateConfirmation(s *bridgeStatus, epoch uint64, observed time.Time) {
	key := statusKey(s.Meeting, s.Node)

	// Новый статус той же команды отменяет старый ready ещё до чтения маршрута:
	// сбой зависимости не должен сохранить подтверждение уже изменившегося Bridge.
	r.mu.Lock()
	current, exists := r.statuses[key]
	if exists && current.epoch == epoch && current.Command == s.Command && current.Generation == s.Generation {
		previous, _ := timestamp(current.Observed)
		if observed.After(previous) && validStatusTransition(current.State, s.State) {
			r.statuses[key] = statusRecord{bridgeStatus: *s, epoch: epoch}
		}
	}
	r.mu.Unlock()
}

func statusEdge(v *route, s *bridgeStatus, observed time.Time) (*edge, error) {
	index := -1
	for i, e := range v.Edges {
		if e.Node == s.Node {
			index = i
			break
		}
	}
	if index == -1 {
		return nil, errUnavailable
	}

	e := &v.Edges[index]
	if e.Command != s.Command || e.Generation != s.Generation || !validStatusTransition(e.State, s.State) {
		return nil, errUnavailable
	}

	prior, _ := timestamp(e.Observed)
	// При одинаковом времени наблюдения принимаем только точный повтор состояния.
	if observed.Before(prior) || observed.Equal(prior) && (e.Instance != s.Instance || e.State != s.State || e.Until != s.Until) {
		return nil, errUnavailable
	}

	return e, nil
}

// failed/stopped завершают сессию этой генерации. Потерянный или запоздавший
// ready не должен воскресить её: новый start получает следующую generation.
func validStatusTransition(current, next string) bool {
	if current == "failed" {
		return next == "failed"
	}
	if current == "stopped" {
		return next == "stopped" || next == "failed"
	}
	return true
}

func (r *Router) confirmStatus(s *bridgeStatus, epoch uint64, observed time.Time) bool {
	key := statusKey(s.Meeting, s.Node)

	r.mu.Lock()
	current, exists := r.statuses[key]
	if exists && current.epoch == epoch && current.Command == s.Command && current.Generation == s.Generation {
		previous, _ := timestamp(current.Observed)
		sameStatus := current.Instance == s.Instance && current.State == s.State && current.Until == s.Until
		if !validStatusTransition(current.State, s.State) || observed.Before(previous) || observed.Equal(previous) && !sameStatus {
			r.mu.Unlock()
			return false
		}
	}

	// Отменяем старый ready до сетевой записи: неудачный CAS не должен оставить
	// сбойный или перезапущенный Bridge доступным по прежнему подтверждению.
	r.statuses[key] = statusRecord{bridgeStatus: *s, epoch: epoch}
	r.mu.Unlock()

	return true
}

func (r *Router) handleStatus(msg *nats.Msg) {
	epoch := r.reconnects()
	s, err := parseStatus(msg.Data, msg.Subject, r.resources, r.now())
	if err != nil || r.ctx.Err() != nil || !r.connected() {
		return
	}

	callCtx, cancel := context.WithTimeout(r.ctx, 2*time.Second)
	defer cancel()

	_ = r.applyStatus(callCtx, s, epoch)
}

func (r *Router) expireStatuses(now time.Time) {
	r.mu.Lock()
	for key, s := range r.statuses {
		observed, _ := timestamp(s.Observed)
		if now.Sub(observed) >= freshness {
			delete(r.statuses, key)
		}
	}
	r.mu.Unlock()
}
