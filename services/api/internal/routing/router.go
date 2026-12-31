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
			existing, err = parseRoute(entry.Value(), meetingID, r.resources)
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
			origin, ok := r.nodes[existing.Root]
			if ok && sameRootProcess(existing, origin) && r.usable(origin, now) {
				r.mu.RUnlock()
				return origin.ID, nil
			}

			// Сформированный каскад нельзя принять за незавершённый начальный маршрут.
			if len(existing.Edges) != 0 {
				r.mu.RUnlock()
				return "", errUnavailable
			}
		}

		origin, ok := r.bestRoot(now)
		r.mu.RUnlock()
		if !ok {
			return "", errUnavailable
		}

		next := route{Version: 1, Meeting: meetingID, Root: origin.ID, RootStarted: *origin.Started,
			Edges: []edge{}, Updated: now.UTC().Format(time.RFC3339Nano)}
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

// Select использует сохранённый маршрут; готовый прямой Edge дополнительно
// подтверждает текущую сессию коротким Core-запросом.
func (r *Router) Select(ctx context.Context, meetingID string) (Node, error) {
	if !identifier.Valid(meetingID) || ctx.Err() != nil {
		return Node{}, errUnavailable
	}

	entry, err := r.routes.Get(ctx, "rooms."+meetingID)
	if err != nil {
		return Node{}, errUnavailable
	}

	v, err := parseRoute(entry.Value(), meetingID, r.resources)
	if err != nil {
		return Node{}, errUnavailable
	}

	r.mu.RLock()
	if ctx.Err() != nil || !r.available() {
		r.mu.RUnlock()
		return Node{}, errUnavailable
	}
	node, err := r.selectRoute(v, false, r.now())
	probe := r.probe
	r.mu.RUnlock()
	if err != nil || node.ID == v.Root {
		return node, err
	}
	if probe == nil {
		r.mu.RLock()
		defer r.mu.RUnlock()
		if ctx.Err() != nil || !r.available() {
			return Node{}, errUnavailable
		}
		return r.selectRoute(v, true, r.now())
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
	latest, err := parseRoute(entry.Value(), meetingID, r.resources)
	if err != nil || latest.Root != v.Root || latest.RootStarted != v.RootStarted {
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
					current.BridgeSession = selected.Command + ":" + selected.Instance
					return current, nil
				}
				break
			}
		}
	}
	// Недоступность sidecar не переносит действующие соединения,
	// но новый участник может безопасно войти на всё ещё доступный Origin.
	return r.selectRoute(latest, true, now)
}

// Validate проверяет конкретное назначение без смены маршрута или выбора другого MR.
// Проверка не требует свободной ёмкости: resume не занимает дополнительного места.
func (r *Router) Validate(ctx context.Context, meetingID string, expected Node) error {
	if !identifier.Valid(meetingID) || !identifier.Valid(expected.ID) || ctx.Err() != nil {
		return errUnavailable
	}
	entry, err := r.routes.Get(ctx, "rooms."+meetingID)
	if err != nil {
		return errUnavailable
	}
	v, err := parseRoute(entry.Value(), meetingID, r.resources)
	if err != nil || v.Root != expected.RootID || v.RootStarted != expected.RootStartedAt {
		return errUnavailable
	}
	r.mu.RLock()
	now := r.now()
	root, rootExists := r.nodes[v.Root]
	node, nodeExists := r.nodes[expected.ID]
	valid := r.available() && rootExists && nodeExists && sameRootProcess(v, root) &&
		r.cascadeHealthy(root, now) && r.cascadeHealthy(node, now)
	probe := r.probe
	var selected edge
	if expected.ID == v.Root {
		valid = valid && expected.BridgeSession == ""
	} else {
		valid = false
		for _, e := range v.Edges {
			if e.Node == expected.ID && e.Command+":"+e.Instance == expected.BridgeSession {
				selected = e
				valid = r.available() && rootExists && nodeExists && sameRootProcess(v, root) &&
					r.cascadeHealthy(root, now) && r.cascadeHealthy(node, now) && r.edgeReady(meetingID, e, now)
				break
			}
		}
	}
	r.mu.RUnlock()
	if !valid || ctx.Err() != nil {
		return errUnavailable
	}
	if expected.ID == v.Root {
		return nil
	}
	if probe == nil {
		return errUnavailable
	}
	call, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	status, err := probe(call, v, selected)
	cancel()
	if err != nil {
		return errUnavailable
	}
	entry, err = r.routes.Get(ctx, "rooms."+meetingID)
	if err != nil {
		return errUnavailable
	}
	latest, err := parseRoute(entry.Value(), meetingID, r.resources)
	if err != nil || latest.Root != v.Root || latest.RootStarted != v.RootStarted {
		return errUnavailable
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	now = r.now()
	root, rootExists = r.nodes[v.Root]
	node, nodeExists = r.nodes[expected.ID]
	if ctx.Err() != nil || !r.available() || !rootExists || !nodeExists || !sameRootProcess(latest, root) ||
		!r.cascadeHealthy(root, now) || !r.cascadeHealthy(node, now) || !probeMatches(&status, &v, &selected, now) {
		return errUnavailable
	}
	for _, e := range latest.Edges {
		if e.Node == selected.Node && e.Upstream == selected.Upstream && e.Generation == selected.Generation &&
			e.Command == selected.Command && e.Instance == selected.Instance && r.edgeReady(meetingID, e, now) {
			return nil
		}
	}
	return errUnavailable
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
