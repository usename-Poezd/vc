package routing

import (
	"errors"
	"regexp"
	"time"
)

var errUnavailable = errors.New("routing unavailable")
var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
var errorCodePattern = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

const freshness = 10 * time.Second
const assignmentMbps = 2.0

// Node содержит публичную точку сигнализации, но не учётные данные узла.
type Node struct {
	ID, URL string
	// Только для Edge после проверки живой пары перед выдачей JWT.
	BridgeSession string
}

type snapshot struct {
	ID      string `json:"node_id"`
	Role    string `json:"role"`
	URL     string `json:"public_ws_url"`
	Status  string `json:"status"`
	Healthy bool   `json:"sfu_healthy"`

	Source    string   `json:"nic_source"`
	Capacity  float64  `json:"uplink_cap_mbps"`
	Used      *float64 `json:"uplink_used_mbps"`
	Available *float64 `json:"uplink_avail_mbps"`

	Rooms        *int64   `json:"active_rooms"`
	Participants *int64   `json:"active_participants"`
	Tracks       *int64   `json:"published_tracks"`
	Loss         *float64 `json:"packet_loss_percent"`
	CPU          *float64 `json:"cpu_percent"`
	Updated      string   `json:"updated_at"`
}

type route struct {
	Version int    `json:"version"`
	Meeting string `json:"meeting_id"`
	Origin  string `json:"origin_node_id"`
	Edges   []edge `json:"edges"`
	Updated string `json:"updated_at"`
}

type edge struct {
	Node       string `json:"node_id"`
	Upstream   string `json:"upstream_node_id"`
	Generation uint64 `json:"generation"`
	Command    string `json:"command_id"`

	State    string `json:"state"`
	Instance string `json:"bridge_instance_id,omitempty"`
	Observed string `json:"observed_at,omitempty"`
	Until    string `json:"ready_until,omitempty"`
}

type bridgeStatus struct {
	Version    int    `json:"version"`
	Command    string `json:"command_id"`
	Meeting    string `json:"meeting_id"`
	Node       string `json:"node_id"`
	Generation uint64 `json:"generation"`
	Instance   string `json:"bridge_instance_id"`

	State    string       `json:"state"`
	Observed string       `json:"observed_at"`
	Until    string       `json:"ready_until,omitempty"`
	Error    *bridgeError `json:"error,omitempty"`
}

type bridgeError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable *bool  `json:"retryable"`
}
