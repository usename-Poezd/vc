package routing

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"dipl/api/internal/identifier"

	"github.com/nats-io/nats.go/jetstream"
)

const casAttempts = 4

// Start готовит запланированную встречу до её активации в SQL. Повтор после сбоя
// фиксации SQL может заменить недоступный Origin. Для уже активной встречи
// Start вызывать нельзя; Select не переносит её на другой Origin.
func (r *Router) Start(ctx context.Context, meetingID string) error {
	if !identifier.Valid(meetingID) {
		return errUnavailable
	}

	for range casAttempts {
		if ctx.Err() != nil {
			return errUnavailable
		}

		entry, err := r.routes.Get(ctx, "rooms."+meetingID)
		missing := errors.Is(err, jetstream.ErrKeyNotFound) || errors.Is(err, jetstream.ErrKeyDeleted)
		if err != nil && !missing {
			return errUnavailable
		}

		var existing route
		if !missing {
			existing, err = parseRoute(entry.Value(), meetingID, r.roles)
			if err != nil {
				return errUnavailable
			}
		}

		r.mu.RLock()
		now := r.now()
		if !r.available() {
			r.mu.RUnlock()
			return errUnavailable
		}

		if !missing {
			origin, ok := r.nodes[existing.Origin]
			if ok && r.usable(origin, now) {
				r.mu.RUnlock()
				return nil
			}

			// Сформированный каскад нельзя принять за незавершённый начальный маршрут.
			if len(existing.Edges) != 0 {
				r.mu.RUnlock()
				return errUnavailable
			}
		}

		origin, ok := r.bestOrigin(now)
		r.mu.RUnlock()
		if !ok {
			return errUnavailable
		}

		next := route{Version: 1, Meeting: meetingID, Origin: origin.ID, Edges: []edge{}, Updated: now.UTC().Format(time.RFC3339Nano)}
		data, err := json.Marshal(next)
		if err != nil {
			return errUnavailable
		}

		if missing {
			_, err = r.routes.Create(ctx, "rooms."+meetingID, data)
		} else {
			_, err = r.routes.Update(ctx, "rooms."+meetingID, data, entry.Revision())
		}

		if err == nil {
			return nil
		}
		if !errors.Is(err, jetstream.ErrKeyExists) {
			return errUnavailable
		}
	}

	return errUnavailable
}

// Select использует только сохранённый маршрут, не создавая рёбер и команд Bridge.
// Ведущий всегда направляется на Origin этого маршрута.
func (r *Router) Select(ctx context.Context, meetingID string, speaker bool) (Node, error) {
	if !identifier.Valid(meetingID) || ctx.Err() != nil {
		return Node{}, errUnavailable
	}

	entry, err := r.routes.Get(ctx, "rooms."+meetingID)
	if err != nil {
		return Node{}, errUnavailable
	}

	v, err := parseRoute(entry.Value(), meetingID, r.roles)
	if err != nil {
		return Node{}, errUnavailable
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	if ctx.Err() != nil || !r.available() {
		return Node{}, errUnavailable
	}

	return r.selectRoute(v, speaker, r.now())
}
