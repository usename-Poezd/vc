package routing

import (
	"time"
)

// selectRoute и помощники выбора вызываются под блокировкой чтения реестра.
func (r *Router) selectRoute(v route, originOnly bool, now time.Time) (Node, error) {
	origin, originExists := r.nodes[v.Root]
	originOK := originExists && sameRootProcess(v, origin) && r.usable(origin, now)

	if originOnly {
		if originOK {
			return Node{ID: origin.ID, RootID: v.Root, RootStartedAt: v.RootStarted}, nil
		}
		return Node{}, errUnavailable
	}

	if originOK && *origin.Used/origin.Capacity < 0.7 {
		return Node{ID: origin.ID, RootID: v.Root, RootStartedAt: v.RootStarted}, nil
	}

	best := r.bestEdge(&v, originOK, now)
	if best.ID != "" {
		return Node{ID: best.ID, RootID: v.Root, RootStartedAt: v.RootStarted, BridgeSession: bridgeSession(v, best.ID)}, nil
	}

	if originOK {
		return Node{ID: origin.ID, RootID: v.Root, RootStartedAt: v.RootStarted}, nil
	}

	return Node{}, errUnavailable
}

func (r *Router) bestEdge(v *route, originOK bool, now time.Time) nodeRecord {
	var best nodeRecord
	if !originOK {
		return best
	}
	for _, e := range v.Edges {
		if e.Upstream != v.Root {
			continue
		}
		n, exists := r.nodes[e.Node]
		if exists && r.usable(n, now) && r.edgeReady(v.Meeting, e, now) && better(n, best) {
			best = n
		}
	}

	return best
}

func bridgeSession(v route, id string) string {
	for _, e := range v.Edges {
		if e.Node == id {
			return e.Command + ":" + e.Instance
		}
	}
	return ""
}

// Срок жизни узла отсчитывается по времени KV, а не по часам отправителя.
func (r *Router) usable(n nodeRecord, now time.Time) bool {
	age := now.Sub(n.created)
	return age >= 0 && age < freshness && n.Status == "online" && n.Healthy &&
		n.Started != nil && *n.Started > 0 && n.Used != nil && n.Available != nil && *n.Available >= assignmentMbps
}

// Корень активной встречи привязан к конкретному процессу SFU.
// Свежее здоровье нового процесса не восстанавливает утраченное состояние комнаты.
func sameRootProcess(v route, n nodeRecord) bool {
	return n.Started != nil && *n.Started == v.RootStarted
}

func (r *Router) available() bool {
	return r.ctx.Err() == nil && r.connected() && r.synced && r.epoch == r.reconnects()
}

func better(a, b nodeRecord) bool {
	return b.ID == "" || *a.Available > *b.Available || *a.Available == *b.Available && a.ID < b.ID
}

func (r *Router) bestRoot(now time.Time) (nodeRecord, bool) {
	var best nodeRecord
	for _, n := range r.nodes {
		if r.usable(n, now) && better(n, best) {
			best = n
		}
	}

	return best, best.ID != ""
}
