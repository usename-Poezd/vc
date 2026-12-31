package tokens

import (
	"context"
	"errors"
	"math"
	"net/url"
	"strconv"
	"time"

	"dipl/api/internal/meetings"
	"dipl/api/internal/routing"
	"github.com/golang-jwt/jwt/v5"
)

// LiveKitKey принадлежит одной SFU. Ключи других нод и API для неё не подходят.
type LiveKitKey struct {
	APIKey string
	Secret []byte
}

// RoutePlanner проверяет доступность маршрута перед выдачей подключения.
type RoutePlanner interface {
	Start(context.Context, string) (string, error)
	Select(context.Context, string) (routing.Node, error)
	RecorderNode(root string) string
}

// Placement связывает выбор маршрута с выдачей токена для конкретной ноды.
// Список доверенных нод и их ключи задаёт оператор, а не телеметрия агента.
type Placement struct {
	RoutePlanner
	Keys      map[string]LiveKitKey
	PublicURL string
}

// Join повторно проверяет маршрут при каждом ручном входе.
func (p Placement) Join(ctx context.Context, meetingID, userID, joinID string, identity meetings.JoinIdentity) (meetings.Connection, error) {
	node, err := p.Select(ctx, meetingID)
	if err != nil {
		return meetings.Connection{}, err
	}

	base, err := url.Parse(p.PublicURL)
	if err != nil || base.Host == "" || base.User != nil || base.RawQuery != "" || base.ForceQuery || base.Fragment != "" || (base.Path != "" && base.Path != "/") || base.Opaque != "" {
		return meetings.Connection{}, errors.New("invalid public signaling URL")
	}
	switch base.Scheme {
	case "https":
		base.Scheme = "wss"
	case "http":
		base.Scheme = "ws"
	default:
		return meetings.Connection{}, errors.New("invalid public signaling URL")
	}
	base.Path = "/signal/" + url.PathEscape(node.ID)
	base.RawPath = ""
	connection, err := p.Keys[node.ID].connection(node, meetingID, userID, joinID, identity)
	if err == nil {
		connection.AudioMode = "native"
		connection.WSURL = base.String()
	}
	return connection, err
}

// RecorderToken разрешает служебному участнику только скрытую подписку на одну комнату.
// Двоеточие в sub недоступно API-пользователям; токен существует только в памяти и Core NATS.
func (k LiveKitKey) RecorderToken(room, recordingID string, now time.Time) (string, error) {
	now = now.UTC().Truncate(time.Second)

	claims := jwt.MapClaims{
		"iss": k.APIKey,
		"sub": "recorder:" + recordingID,
		"nbf": now.Unix(),
		"exp": now.Add(time.Minute).Unix(),
		"video": jwt.MapClaims{
			"room":         room,
			"roomJoin":     true,
			"canSubscribe": true,

			"canPublish":     false,
			"canPublishData": false,
			"hidden":         true,
			"recorder":       true,
		},
	}

	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(k.Secret)
}

// BridgeToken разрешает двунаправленное медиареле на обеих SFU.
// Служебная identity видима участникам, но не может публиковать данные.
func (k LiveKitKey) BridgeToken(room, edgeID, originID, commandID string, rootStartedAt float64, now time.Time) (string, error) {
	if !validRootStartedAt(rootStartedAt) {
		return "", errors.New("missing root process assignment")
	}
	now = now.UTC().Truncate(time.Second)
	claims := jwt.MapClaims{
		"iss":        k.APIKey,
		"sub":        "bridge:" + edgeID,
		"attributes": jwt.MapClaims{"vks_root_id": originID, "vks_root_started_at": strconv.FormatFloat(rootStartedAt, 'f', -1, 64), "vks_bridge_command": commandID},
		"nbf":        now.Unix(),
		"exp":        now.Add(time.Minute).Unix(),
		"video": jwt.MapClaims{
			"room":                 room,
			"roomJoin":             true,
			"canSubscribe":         true,
			"canPublish":           true,
			"canPublishData":       false,
			"hidden":               false,
			"canUpdateOwnMetadata": false,
		},
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(k.Secret)
}

func validRootStartedAt(value float64) bool {
	return value > 0 && !math.IsNaN(value) && !math.IsInf(value, 0)
}

func (k LiveKitKey) connection(node routing.Node, room, user, joinID string, identity meetings.JoinIdentity) (meetings.Connection, error) {
	if k.APIKey == "" || len(k.Secret) == 0 || node.RootID == "" || !validRootStartedAt(node.RootStartedAt) {
		return meetings.Connection{}, errors.New("missing signaling assignment")
	}
	// В JWT время задаётся в секундах. Вернём клиенту ту же границу без долей секунды.
	now := time.Now().UTC().Truncate(time.Second)
	expires := now.Add(time.Minute)
	attributes := jwt.MapClaims{
		"vks_session_id":         joinID,
		"vks_root_id":            node.RootID,
		"vks_root_started_at":    strconv.FormatFloat(node.RootStartedAt, 'f', -1, 64),
		"vks_is_host":            strconv.FormatBool(identity.IsHost),
		"vks_default_microphone": strconv.FormatBool(identity.DefaultMicrophone),
		"vks_default_camera":     strconv.FormatBool(identity.DefaultCamera),
		"vks_default_screen":     strconv.FormatBool(identity.DefaultScreen),
	}
	if node.BridgeSession != "" {
		attributes["vks_bridge_session"] = node.BridgeSession
	}

	claims := jwt.MapClaims{
		"iss":        k.APIKey,
		"sub":        user,
		"name":       identity.Name,
		"nbf":        now.Unix(),
		"exp":        expires.Unix(),
		"attributes": attributes,
		"video": jwt.MapClaims{
			"room":         room,
			"roomJoin":     true,
			"canSubscribe": true,

			// Публикация закрыта до подтверждения текущей сессии SFU.
			"canPublish":           false,
			"canPublishData":       false,
			"canUpdateOwnMetadata": false,
		},
	}

	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(k.Secret)
	if err != nil {
		return meetings.Connection{}, err
	}

	return meetings.Connection{
		MeetingID:     room,
		RoomName:      room,
		NodeID:        node.ID,
		RootID:        node.RootID,
		RootStartedAt: node.RootStartedAt,
		BridgeSession: node.BridgeSession,
		Token:         token,
		ExpiresAt:     expires,
	}, nil
}
