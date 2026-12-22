package routing

import (
	"encoding/json"

	"dipl/api/internal/identifier"
)

func parseRoute(data []byte, meeting string, roles map[string]string) (route, error) {
	var v route
	if decode(data, &v, "version", "meeting_id", "origin_node_id", "edges", "updated_at") != nil {
		return v, errUnavailable
	}

	if v.Version != 1 || v.Meeting != meeting || !identifier.Valid(meeting) || roles[v.Origin] != "origin" || v.Edges == nil {
		return v, errUnavailable
	}
	if _, ok := timestamp(v.Updated); !ok {
		return v, errUnavailable
	}

	// Вложенные рёбра проверяются отдельно: обязательные поля не могут быть null.
	var raw struct {
		Edges []json.RawMessage `json:"edges"`
	}
	_ = json.Unmarshal(data, &raw)

	byID := make(map[string]int, len(v.Edges))
	for i := range v.Edges {
		e := &v.Edges[i]
		if decode(raw.Edges[i], e, "node_id", "upstream_node_id", "generation", "command_id", "state") != nil || roles[e.Node] != "edge" || !identifier.Valid(e.Upstream) || e.Generation == 0 || !uuidPattern.MatchString(e.Command) {
			return v, errUnavailable
		}

		if _, exists := byID[e.Node]; exists {
			return v, errUnavailable
		}
		byID[e.Node] = i

		if validateEdgeState(raw.Edges[i], e) != nil {
			return v, errUnavailable
		}
	}

	if validateRouteGraph(&v, byID) != nil {
		return v, errUnavailable
	}

	return v, nil
}

func validateEdgeState(data []byte, e *edge) error {
	switch e.State {
	case "pending", "starting", "ready", "stopped", "failed":
	default:
		return errUnavailable
	}

	var fields map[string]json.RawMessage
	_ = json.Unmarshal(data, &fields)
	if _, present := fields["bridge_instance_id"]; present && !uuidPattern.MatchString(e.Instance) {
		return errUnavailable
	}

	if _, present := fields["observed_at"]; present {
		if _, ok := timestamp(e.Observed); !ok {
			return errUnavailable
		}
	}
	if _, present := fields["ready_until"]; present && e.State != "ready" {
		return errUnavailable
	}

	if e.State == "ready" {
		observed, ok := timestamp(e.Observed)
		until, untilOK := timestamp(e.Until)
		if !ok || !untilOK || !uuidPattern.MatchString(e.Instance) || !until.After(observed) || until.Sub(observed) > freshness {
			return errUnavailable
		}
	} else if e.Until != "" {
		return errUnavailable
	}

	return nil
}

func validateRouteGraph(v *route, byID map[string]int) error {
	// Трёхцветный обход обнаруживает циклы за линейное время, в том числе в глубоких каскадах.
	colors := make(map[string]uint8, len(v.Edges))

	for _, e := range v.Edges {
		current := e.Node
		var path []string

		for current != v.Origin && colors[current] != 2 {
			i, exists := byID[current]
			if !exists || colors[current] == 1 {
				return errUnavailable
			}

			colors[current] = 1
			path = append(path, current)
			current = v.Edges[i].Upstream
		}

		for _, id := range path {
			colors[id] = 2
		}
	}

	return nil
}
