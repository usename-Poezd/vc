package routing

import (
	"time"
)

// selectRoute и помощники выбора вызываются под блокировкой чтения реестра.
func (r *Router) selectRoute(v route, speaker bool, now time.Time) (Node, error) {
	origin, originExists := r.nodes[v.Origin]
	originOK := originExists && origin.Role == "origin" && r.usable(origin, now)

	if speaker {
		if originOK {
			return Node{ID: origin.ID, URL: origin.URL}, nil
		}
		return Node{}, errUnavailable
	}

	if originOK && *origin.Used/origin.Capacity < 0.7 {
		return Node{ID: origin.ID, URL: origin.URL}, nil
	}

	best := r.bestEdge(&v, originOK, now)
	if best.ID != "" {
		return Node{ID: best.ID, URL: best.URL}, nil
	}

	if originOK {
		return Node{ID: origin.ID, URL: origin.URL}, nil
	}

	return Node{}, errUnavailable
}

func (r *Router) bestEdge(v *route, originOK bool, now time.Time) nodeRecord {
	byID := make(map[string]edge, len(v.Edges))
	for _, e := range v.Edges {
		byID[e.Node] = e
	}

	// Сохранённый граф уже проверен на циклы. Кешируем доступность цепочек,
	// чтобы не обходить общих предков повторно.
	eligible := map[string]bool{v.Origin: originOK}
	known := map[string]bool{v.Origin: true}

	var best nodeRecord
	for _, e := range v.Edges {
		current := e.Node
		var path []string
		for !known[current] {
			path = append(path, current)
			current = byID[current].Upstream
		}

		upstreamOK := eligible[current]
		for i := len(path) - 1; i >= 0; i-- {
			id := path[i]
			n, exists := r.nodes[id]
			upstreamOK = upstreamOK && exists && n.Role == "edge" && r.usable(n, now) && r.edgeReady(v.Meeting, byID[id], now)
			known[id] = true
			eligible[id] = upstreamOK
		}

		n := r.nodes[e.Node]
		if eligible[e.Node] && better(n, best) {
			best = n
		}
	}

	return best
}

// Срок жизни узла отсчитывается по времени KV, а не по часам отправителя.
func (r *Router) usable(n nodeRecord, now time.Time) bool {
	age := now.Sub(n.created)
	return age >= 0 && age < freshness && n.Status == "online" && n.Healthy && n.Used != nil && n.Available != nil && *n.Available >= assignmentMbps
}

func (r *Router) available() bool {
	return r.ctx.Err() == nil && r.connected() && r.synced && r.epoch == r.reconnects()
}

func better(a, b nodeRecord) bool {
	return b.ID == "" || *a.Available > *b.Available || *a.Available == *b.Available && a.ID < b.ID
}

func (r *Router) bestOrigin(now time.Time) (nodeRecord, bool) {
	var best nodeRecord
	for _, n := range r.nodes {
		if n.Role == "origin" && r.usable(n, now) && better(n, best) {
			best = n
		}
	}

	return best, best.ID != ""
}
