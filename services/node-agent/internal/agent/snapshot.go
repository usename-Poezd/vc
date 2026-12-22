package agent

import (
	"sync"
	"time"
)

// Snapshot описывает состояние узла для публикации; nil означает неизвестное значение,
// а не нулевую нагрузку. Неизвестные поля сохраняются в JSON как null.
type Snapshot struct {
	NodeID      string `json:"node_id"`
	Role        string `json:"role"`
	PublicWSURL string `json:"public_ws_url"`
	Status      string `json:"status"`
	SFUHealthy  bool   `json:"sfu_healthy"`

	NICSource       string   `json:"nic_source"`
	UplinkCapMbps   float64  `json:"uplink_cap_mbps"`
	UplinkUsedMbps  *float64 `json:"uplink_used_mbps"`
	UplinkAvailMbps *float64 `json:"uplink_avail_mbps"`

	ActiveRooms        *int64   `json:"active_rooms"`
	ActiveParticipants *int64   `json:"active_participants"`
	PublishedTracks    *int64   `json:"published_tracks"`
	PacketLossPercent  *float64 `json:"packet_loss_percent"`

	CPUPercent *float64  `json:"cpu_percent"`
	UpdatedAt  time.Time `json:"updated_at"`
}

func initialSnapshot(c Config) Snapshot {
	return Snapshot{NodeID: c.NodeID, Role: c.Role, PublicWSURL: c.PublicWSURL, Status: "unhealthy", NICSource: c.NICSource, UplinkCapMbps: c.UplinkCapMbps}
}

// Хранилище связывает планировщик с публикацией без очереди устаревших снимков.
// Значения за указателями не меняются после записи, поэтому достаточно копии структуры.
type snapshotStore struct {
	mu    sync.Mutex
	value Snapshot
}

func (s *snapshotStore) get() Snapshot { s.mu.Lock(); defer s.mu.Unlock(); return s.value }

func (s *snapshotStore) set(v Snapshot) { s.mu.Lock(); s.value = v; s.mu.Unlock() }
