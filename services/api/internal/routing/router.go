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
func (r *Router) Start(ctx context.Context, meetingID string) (string, error) {
	if !identifier.Valid(meetingID) {
		return "", errUnavailable
	}

	for range casAttempts {
		if ctx.Err() != nil {
			return "", errUnavailable
		}

		entry, err := r.routes.Get(ctx, "rooms."+meetingID)
		missing := errors.Is(err, jetstream.ErrKeyNotFound) || errors.Is(err, jetstream.ErrKeyDeleted)
		if err != nil && !missing {
			return "", errUnavailable
		}

		var existing route
		if !missing {
			existing, err = parseRoute(entry.Value(), meetingID, r.roles)
			if err != nil {
				return "", errUnavailable
			}
		}

		r.mu.RLock()
		now := r.now()
		if !r.available() {
			r.mu.RUnlock()
			return "", errUnavailable
		}

		if !missing {
			origin, ok := r.nodes[existing.Origin]
			if ok && r.usable(origin, now) {
				r.mu.RUnlock()
				return origin.ID, nil
			}

			// Сформированный каскад нельзя принять за незавершённый начальный маршрут.
			if len(existing.Edges) != 0 {
				r.mu.RUnlock()
				return "", errUnavailable
			}
		}

		origin, ok := r.bestOrigin(now)
		r.mu.RUnlock()
		if !ok {
			return "", errUnavailable
		}

		next := route{Version: 1, Meeting: meetingID, Origin: origin.ID, Edges: []edge{}, Updated: now.UTC().Format(time.RFC3339Nano)}
		data, err := json.Marshal(next)
		if err != nil {
			return "", errUnavailable
		}

		if missing {
			_, err = r.routes.Create(ctx, "rooms."+meetingID, data)
		} else {
			_, err = r.routes.Update(ctx, "rooms."+meetingID, data, entry.Revision())
		}

		if err == nil {
			return origin.ID, nil
		}
		if !errors.Is(err, jetstream.ErrKeyExists) {
			return "", errUnavailable
		}
	}

	return "", errUnavailable
}

// Select использует сохранённый маршрут; готовый Edge дополнительно подтверждает
// текущую сессию коротким Core-запросом. speaker требует Origin для вебинара;
// в конференции Placement использует общий маршрут независимо от роли.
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
	if ctx.Err() != nil || !r.available() {
		r.mu.RUnlock()
		return Node{}, errUnavailable
	}
	node, err := r.selectRoute(v, speaker, r.now())
	probe := r.probe
	r.mu.RUnlock()
	if err != nil || speaker || node.ID == v.Origin || probe == nil {
		return node, err
	}

	var selected edge
	for _, e := range v.Edges {
		if e.Node == node.ID {
			selected = e
			break
		}
	}
	call, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	status, probeErr := probe(call, v, selected)
	cancel()

	// Пока шёл запрос, controller мог сменить generation или получить failed.
	// Ответ не изменяет KV и не заменяет проверку актуальной локальной lease.
	entry, err = r.routes.Get(ctx, "rooms."+meetingID)
	if err != nil {
		return Node{}, errUnavailable
	}
	latest, err := parseRoute(entry.Value(), meetingID, r.roles)
	if err != nil || latest.Origin != v.Origin {
		return Node{}, errUnavailable
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	now := r.now()
	if ctx.Err() != nil || !r.available() {
		return Node{}, errUnavailable
	}
	if probeErr == nil && probeMatches(&status, &v, &selected, now) {
		for _, e := range latest.Edges {
			if e.Node == selected.Node && e.Command == selected.Command && e.Generation == selected.Generation &&
				e.Instance == selected.Instance && e.Upstream == selected.Upstream {
				current, err := r.selectRoute(latest, false, now)
				if err == nil && current.ID == selected.Node {
					return current, nil
				}
				break
			}
		}
	}
	// Недоступность sidecar не переносит спикеров и уже подключённых зрителей,
	// но новый зритель может безопасно войти на всё ещё доступный Origin.
	return r.selectRoute(latest, true, now)
}

func probeMatches(s *bridgeStatus, v *route, e *edge, now time.Time) bool {
	if s.Version != 1 || s.State != "ready" || s.Meeting != v.Meeting || s.Node != e.Node ||
		s.Command != e.Command || s.Generation != e.Generation || s.Instance != e.Instance || s.Error != nil {
		return false
	}
	observed, observedOK := timestamp(s.Observed)
	until, untilOK := timestamp(s.Until)
	prior, _ := timestamp(e.Observed)
	return observedOK && untilOK && !observed.After(now) && !observed.Before(prior) &&
		now.Sub(observed) < freshness && until.After(now) && until.After(observed) && until.Sub(observed) <= freshness
}
