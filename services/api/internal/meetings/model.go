package meetings

import (
	"context"
	"time"
)

// Principal — проверенная учётная запись API, а не идентификатор LiveKit.
// MeetingID ограничивает приглашение одной встречей; роль организатора не даёт прав на чужие встречи.
type Principal struct {
	UserID      string
	Organizer   bool
	MeetingID   string
	DisplayName string
	SessionKind string
}

// Connection содержит краткоживущие параметры подключения пользователя к LiveKit.
type Connection struct {
	MeetingID string `json:"meeting_id"`
	NodeID    string `json:"node_id"`
	WSURL     string `json:"ws_url"`
	RoomName  string `json:"room_name"`

	Token         string    `json:"token"`
	ExpiresAt     time.Time `json:"expires_at"`
	AudioMode     string    `json:"audio_mode"`
	RootID        string    `json:"-"`
	RootStartedAt float64   `json:"-"`
	BridgeSession string    `json:"-"`
}

// Placement проверяет текущую ёмкость и готовность маршрута при каждой выдаче подключения.
// Методы вызываются под блокировкой строки встречи и должны учитывать отмену контекста.
type Placement interface {
	Start(context.Context, string) (string, error)
	RecorderNode(root string) string
	Join(ctx context.Context, meetingID, userID, joinID string, identity JoinIdentity) (Connection, error)
}

// JoinIdentity contains only API-authorized initial rights, never dynamic grants.
type JoinIdentity struct {
	IsHost            bool
	Name              string
	DefaultMicrophone bool
	DefaultCamera     bool
	DefaultScreen     bool
}

type states struct {
	Meeting       string `json:"meeting_state"`
	Recording     string `json:"recording_state"`
	Transcription string `json:"transcription_state"`
	Analysis      string `json:"analysis_state"`
}

// MediaPermissions permits participants to enable individual capture sources themselves.
type MediaPermissions struct {
	Microphone bool `json:"microphone"`
	Camera     bool `json:"camera"`
	Screen     bool `json:"screen"`
}

type meeting struct {
	ID                 string           `json:"meeting_id"`
	Title              string           `json:"title"`
	DefaultPermissions MediaPermissions `json:"default_permissions"`

	CreatedAt  time.Time  `json:"created_at"`
	StartedAt  *time.Time `json:"started_at"`
	EndedAt    *time.Time `json:"ended_at"`
	DurationMS *int64     `json:"duration_ms"`

	States      states  `json:"states"`
	ManifestKey *string `json:"manifest_key"`
	MediaKey    *string `json:"media_key"`

	owner     *string
	ownerKind string
	expired   bool
}

type pageCursor struct {
	CreatedAt time.Time `json:"created_at"`
	MeetingID string    `json:"meeting_id"`
}

func (p Principal) canCreate() bool {
	return p.MeetingID == "" && ((p.SessionKind == "" && p.Organizer) ||
		(p.SessionKind == "account" && !p.Organizer))
}

func (m meeting) host(p Principal) bool {
	return m.owner != nil && *m.owner != "" && *m.owner == p.UserID && m.ownerKind == p.SessionKind &&
		(p.canCreate() || (p.SessionKind == "anonymous" && !p.Organizer && p.MeetingID == m.ID))
}

// Старые встречи без владельца недоступны даже по приглашению.
func (m meeting) readable(p Principal) bool {
	return m.host(p) || (m.owner != nil && *m.owner != "" && p.SessionKind == "" && p.MeetingID == m.ID)
}

// Повтор уже выполненного перехода не должен заново запускать внешние операции.
func transition(current, action string) (string, bool, error) {
	var from, to string
	switch action {
	case "start":
		from, to = "scheduled", "live"
	case "end":
		from, to = "live", "ended"
	case "cancel":
		from, to = "scheduled", "cancelled"
	default:
		return "", false, invalidRequest
	}

	if current == to {
		return to, false, nil
	}
	if current != from {
		return "", false, invalidState
	}

	return to, true, nil
}
