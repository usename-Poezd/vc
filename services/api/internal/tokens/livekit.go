package tokens

import (
	"context"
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
}

// Placement связывает выбор маршрута с выдачей токена для конкретной ноды.
// Список доверенных нод и их ключи задаёт оператор, а не телеметрия агента.
type Placement struct {
	RoutePlanner
	Keys map[string]LiveKitKey
}

// Join повторно проверяет маршрут при каждом ручном входе.
func (p Placement) Join(ctx context.Context, meetingID, userID, joinID string) (meetings.Connection, error) {
	node, err := p.Select(ctx, meetingID)
	if err != nil {
		return meetings.Connection{}, err
	}

	connection, err := p.Keys[node.ID].connection(node, meetingID, userID, joinID)
	if err == nil {
		connection.AudioMode = "native"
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
func (k LiveKitKey) BridgeToken(room, edgeID, originID, commandID string, now time.Time) (string, error) {
	now = now.UTC().Truncate(time.Second)
	claims := jwt.MapClaims{
		"iss":        k.APIKey,
		"sub":        "bridge:" + edgeID,
		"attributes": jwt.MapClaims{"vks_origin_id": originID, "vks_bridge_command": commandID},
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

func (k LiveKitKey) connection(node routing.Node, room, user, joinID string) (meetings.Connection, error) {
	// В JWT время задаётся в секундах. Вернём клиенту ту же границу без долей секунды.
	now := time.Now().UTC().Truncate(time.Second)
	expires := now.Add(time.Minute)
	attributes := jwt.MapClaims{"vks_join_id": joinID}
	if node.BridgeSession != "" {
		attributes["vks_bridge_session"] = node.BridgeSession
	}

	claims := jwt.MapClaims{
		"iss":        k.APIKey,
		"sub":        user,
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
		MeetingID: room,
		RoomName:  room,
		NodeID:    node.ID,
		WSURL:     node.URL,
		Token:     token,
		ExpiresAt: expires,
	}, nil
}
