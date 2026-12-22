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

// Placement связывает выбор маршрута с выдачей токена для конкретной ноды.
// Список доверенных нод и их ключи задаёт оператор, а не телеметрия агента.
type Placement struct {
	*routing.Router
	Keys map[string]LiveKitKey
}

// Join повторно проверяет маршрут при каждом входе, в том числе после смены роли.
func (p Placement) Join(ctx context.Context, meetingID, userID string, speaker bool) (meetings.Connection, error) {
	node, err := p.Select(ctx, meetingID, speaker)
	if err != nil {
		return meetings.Connection{}, err
	}

	return p.Keys[node.ID].connection(node, meetingID, userID, speaker)
}

func (k LiveKitKey) connection(node routing.Node, room, user string, publish bool) (meetings.Connection, error) {
	// В JWT время задаётся в секундах. Вернём клиенту ту же границу без долей секунды.
	now := time.Now().UTC().Truncate(time.Second)
	expires := now.Add(time.Minute)

	claims := jwt.MapClaims{
		"iss": k.APIKey,
		"sub": user,
		"nbf": now.Unix(),
		"exp": expires.Unix(),
		"video": jwt.MapClaims{
			"room":         room,
			"roomJoin":     true,
			"canSubscribe": true,

			// Пропущенное разрешение LiveKit может считать выданным.
			// Для зрителя важно передать именно false.
			"canPublish":     publish,
			"canPublishData": false,
		},
	}

	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(k.Secret)
	if err != nil {
		return meetings.Connection{}, err
	}

	return meetings.Connection{
		MeetingID:  room,
		RoomName:   room,
		NodeID:     node.ID,
		WSURL:      node.URL,
		Token:      token,
		ExpiresAt:  expires,
		CanPublish: publish,
	}, nil
}
