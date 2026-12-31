package routing

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const cascadeThreshold = 0.7
const bridgeMbps = 4.0

type bridgeAttempt struct {
	command string
	since   time.Time
}

// BridgeSigner выпускает двунаправленный медиатокен для одной стороны каскада.
// Обе стороны видимы в комнате; edgeID задаёт служебную identity.
type BridgeSigner func(nodeID, meetingID, edgeID, originID, commandID string, rootStartedAt float64, now time.Time) (string, error)

type bridgeConnection struct {
	URL   string `json:"ws_url"`
	Room  string `json:"room_name"`
	Token string `json:"token"`
}

type bridgeCommand struct {
	Version    int    `json:"version"`
	Command    string `json:"command_id"`
	Meeting    string `json:"meeting_id"`
	Node       string `json:"node_id"`
	Generation uint64 `json:"generation"`
	Operation  string `json:"operation"`
	Issued     string `json:"issued_at"`
	Expires    string `json:"expires_at"`

	UpstreamNode string            `json:"upstream_node_id,omitempty"`
	Upstream     *bridgeConnection `json:"upstream,omitempty"`
	Edge         *bridgeConnection `json:"edge,omitempty"`
}

func commandIDNew() (string, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", err
	}
	id[6] = id[6]&0x0f | 0x40
	id[8] = id[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:]), nil
}

func nextEdge(e edge, state string) (edge, error) {
	if e.Generation == math.MaxUint64 {
		return edge{}, errUnavailable
	}
	id, err := commandIDNew()
	if err != nil {
		return edge{}, err
	}
	return edge{Node: e.Node, Upstream: e.Upstream, Generation: e.Generation + 1, Command: id, State: state}, nil
}

// planCascade вызывается под Lock реестра. Действующие мосты не сворачиваются
// при падении нагрузки: уже подключённые зрители должны продолжать получать медиа.
func (r *Router) planCascade(v *route, live bool, now time.Time) (bool, error) {
	if live {
		root, exists := r.nodes[v.Root]
		if !exists || !sameRootProcess(*v, root) {
			return false, errUnavailable
		}
	}
	changed := false
	var recovering map[string]bool
	for i, e := range v.Edges {
		state := ""
		if !live && e.State != "stopped" {
			state = "stopped"
		} else if live && (e.State == "failed" || e.State == "stopped") {
			state = "pending"
			if recovering == nil {
				recovering = make(map[string]bool)
			}
			recovering[e.Node] = true
		}
		if state != "" {
			next, err := nextEdge(e, state)
			if err != nil {
				return false, err
			}
			v.Edges[i] = next
			changed = true
		}
	}
	if !live {
		for _, e := range v.Edges {
			delete(r.attempts, statusKey(v.Meeting, e.Node))
		}
		return changed, nil
	}

	origin, ok := r.nodes[v.Root]
	if !ok || !r.cascadeHealthy(origin, now) || origin.Used == nil || origin.Available == nil ||
		*origin.Available < bridgeMbps || *origin.Used/origin.Capacity < cascadeThreshold {
		return changed, nil
	}

	assigned := make(map[string]bool, len(v.Edges)+1)
	assigned[v.Root] = true
	for _, e := range v.Edges {
		assigned[e.Node] = true
		// После явного failed пробуем также свободный Edge; повторяющийся сбой
		// одного моста не должен навсегда блокировать масштабирование встречи.
		if !recovering[e.Node] && r.bridgeCapacityReserved(v.Meeting, e, now) {
			return changed, nil
		}
	}

	var best nodeRecord
	for id, n := range r.nodes {
		if !assigned[id] && r.usable(n, now) && *n.Available >= bridgeMbps &&
			*n.Used/n.Capacity < cascadeThreshold && better(n, best) {
			best = n
		}
	}
	if best.ID == "" {
		return changed, nil
	}
	e, err := nextEdge(edge{Node: best.ID, Upstream: v.Root}, "pending")
	if err != nil {
		return false, err
	}
	v.Edges = append(v.Edges, e)
	r.rememberAttempt(v.Meeting, e, now)
	return true, nil
}

func (r *Router) rememberAttempt(meeting string, e edge, now time.Time) bridgeAttempt {
	if r.attempts == nil {
		r.attempts = make(map[string]bridgeAttempt)
	}
	key := statusKey(meeting, e.Node)
	a, exists := r.attempts[key]
	if !exists || a.command != e.Command {
		a = bridgeAttempt{command: e.Command, since: now}
		r.attempts[key] = a
	}
	return a
}

func (r *Router) bridgeCapacityReserved(meeting string, e edge, now time.Time) bool {
	n, exists := r.nodes[e.Node]
	if !exists || !r.usable(n, now) || *n.Used/n.Capacity >= cascadeThreshold {
		return false
	}
	if r.edgeReady(meeting, e, now) {
		delete(r.attempts, statusKey(meeting, e.Node))
		return true
	}
	// На запуск/восстановление даём один интервал freshness. Если sidecar
	// недоступен при здоровом Node Agent, следующий Edge всё равно запустится.
	a := r.rememberAttempt(meeting, e, now)
	return now.Sub(a.since) < freshness
}

func (r *Router) cascadeHealthy(n nodeRecord, now time.Time) bool {
	age := now.Sub(n.created)
	return age >= 0 && age < freshness && n.Status == "online" && n.Healthy
}

// reconcileCascade сохраняет intent до публикации. CAS-конфликт всегда перечитывает
// маршрут: проигравший экземпляр API не публикует свою неподтверждённую генерацию.
func (r *Router) reconcileCascade(ctx context.Context, meeting string, live bool) (route, error) {
	for range casAttempts {
		entry, err := r.routes.Get(ctx, "rooms."+meeting)
		if errors.Is(err, jetstream.ErrKeyNotFound) || errors.Is(err, jetstream.ErrKeyDeleted) {
			return route{}, nil
		}
		if err != nil {
			return route{}, errUnavailable
		}
		v, err := parseRoute(entry.Value(), meeting, r.resources)
		if err != nil {
			return route{}, err
		}

		r.mu.Lock()
		now := r.now()
		if ctx.Err() != nil || !r.available() {
			r.mu.Unlock()
			return route{}, errUnavailable
		}
		changed, err := r.planCascade(&v, live, now)
		r.mu.Unlock()
		if err != nil {
			return route{}, err
		}
		if !changed {
			return v, nil
		}

		// Удаляем подтверждения до записи; даже конкурентный Select со старым
		// снимком не должен использовать ребро, которое сейчас останавливается.
		r.mu.Lock()
		for _, e := range v.Edges {
			s, exists := r.statuses[statusKey(meeting, e.Node)]
			if exists && (s.Command != e.Command || s.Generation != e.Generation) {
				delete(r.statuses, statusKey(meeting, e.Node))
			}
		}
		r.mu.Unlock()

		v.Updated = now.UTC().Format(time.RFC3339Nano)
		data, err := json.Marshal(v)
		if err != nil {
			return route{}, err
		}
		if _, err = r.routes.Update(ctx, "rooms."+meeting, data, entry.Revision()); err == nil {
			return v, nil
		}
		if !errors.Is(err, jetstream.ErrKeyExists) {
			return route{}, errUnavailable
		}
	}
	return route{}, errUnavailable
}

func (c *BridgeController) command(v route, e edge, live bool, now time.Time) (bridgeCommand, error) {
	observedNow := now
	// JWT timestamps имеют секундную точность; expires_at не может пережить JWT.
	now = now.UTC().Truncate(time.Second)
	cmd := bridgeCommand{Version: 1, Command: e.Command, Meeting: v.Meeting, Node: e.Node,
		Generation: e.Generation, Operation: "stop", Issued: now.Format(time.RFC3339Nano),
		Expires: now.Add(time.Minute).Format(time.RFC3339Nano)}
	if !live {
		return cmd, nil
	}
	if e.Upstream != v.Root || e.State == "stopped" || e.State == "failed" {
		return bridgeCommand{}, errUnavailable
	}

	r := c.router
	r.mu.RLock()
	upstream, upOK := r.nodes[e.Upstream]
	edgeNode, edgeOK := r.nodes[e.Node]
	available := r.available() && upOK && edgeOK && sameRootProcess(v, upstream) &&
		r.cascadeHealthy(upstream, observedNow) && r.cascadeHealthy(edgeNode, observedNow)
	r.mu.RUnlock()
	if !available {
		return bridgeCommand{}, errUnavailable
	}
	upURL, edgeURL := r.resources[e.Upstream].SignalingURL, r.resources[e.Node].SignalingURL
	if upURL == "" || edgeURL == "" {
		return bridgeCommand{}, errUnavailable
	}
	upToken, err := c.sign(e.Upstream, v.Meeting, e.Node, v.Root, e.Command, v.RootStarted, now)
	if err != nil {
		return bridgeCommand{}, err
	}
	edgeToken, err := c.sign(e.Node, v.Meeting, e.Node, v.Root, e.Command, v.RootStarted, now)
	if err != nil {
		return bridgeCommand{}, err
	}
	cmd.Operation, cmd.UpstreamNode = "start", e.Upstream
	cmd.Upstream = &bridgeConnection{URL: upURL, Room: v.Meeting, Token: upToken}
	cmd.Edge = &bridgeConnection{URL: edgeURL, Room: v.Meeting, Token: edgeToken}
	return cmd, nil
}
