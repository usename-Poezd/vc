package routing

import (
	"encoding/json"

	"dipl/api/internal/identifier"
)

func parseRoute(data []byte, meeting string, resources map[string]Resource) (route, error) {
	var v route
	if decode(data, &v, "version", "meeting_id", "root_node_id", "root_started_at", "edges", "updated_at") != nil {
		return v, errUnavailable
	}

	if v.Version != 1 || v.Meeting != meeting || !identifier.Valid(meeting) || resources[v.Root].ID != v.Root || v.Root == "" || v.Edges == nil {
		return v, errUnavailable
	}
	if _, ok := timestamp(v.Updated); !ok || !finite(v.RootStarted) || v.RootStarted <= 0 {
		return v, errUnavailable
	}

	// Вложенные рёбра проверяются отдельно: обязательные поля не могут быть null.
	var raw struct {
		Edges []json.RawMessage `json:"edges"`
	}
	_ = json.Unmarshal(data, &raw)

	seen := make(map[string]bool, len(v.Edges))
	for i := range v.Edges {
		e := &v.Edges[i]
		if decode(raw.Edges[i], e, "node_id", "parent_id", "generation", "command_id", "state") != nil || resources[e.Node].ID != e.Node || e.Node == "" || e.Generation == 0 || !uuidPattern.MatchString(e.Command) {
			return v, errUnavailable
		}

		if seen[e.Node] || e.Node == v.Root || e.Upstream != v.Root {
			return v, errUnavailable
		}
		seen[e.Node] = true

		if validateEdgeState(raw.Edges[i], e) != nil {
			return v, errUnavailable
		}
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
