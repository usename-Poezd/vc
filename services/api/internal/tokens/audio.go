package tokens

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"dipl/api/internal/identifier"

	"github.com/golang-jwt/jwt/v5"
)

// CorePublisher publishes ephemeral commands without buffering during reconnect.
// A flush confirms broker connectivity, not that an audio worker accepted a command.
type CorePublisher interface {
	IsConnected() bool
	Publish(string, []byte) error
	FlushWithContext(context.Context) error
}

type audioCommand struct {
	Version     int    `json:"version"`
	NodeID      string `json:"node_id"`
	MeetingID   string `json:"meeting_id"`
	UserID      string `json:"user_id"`
	IssuedAt    string `json:"issued_at"`
	ExpiresAt   string `json:"expires_at"`
	SourceToken string `json:"source_token"`
	SlotToken   string `json:"slot_token"`
}

// Audio provisions a personal audio subscriber on the same SFU as the last join.
// The handler checks that assignment under its meeting lock; keys are operator-owned.
func (p Placement) Audio(ctx context.Context, nodeID, meetingID, userID string) (string, error) {
	key, ok := p.Keys[nodeID]
	if !ok || key.APIKey == "" || len(key.Secret) == 0 || !identifier.Valid(nodeID) ||
		!identifier.Valid(meetingID) || !identifier.Valid(userID) || p.AudioNATS == nil ||
		!p.AudioNATS.IsConnected() || ctx.Err() != nil {
		return "", errors.New("audio dependency unavailable")
	}

	now := time.Now().UTC().Truncate(time.Second)
	room := "audio:" + meetingID + ":" + userID
	source, err := key.audioToken(meetingID, "audio:source", false, true, false, true, now)
	if err != nil {
		return "", err
	}
	slots, err := key.audioToken(room, "audio:slots", true, false, true, false, now)
	if err != nil {
		return "", err
	}
	subscriber, err := key.audioToken(room, userID, false, true, false, false, now)
	if err != nil {
		return "", err
	}
	command := audioCommand{Version: 1, NodeID: nodeID, MeetingID: meetingID, UserID: userID,
		IssuedAt: now.Format(time.RFC3339), ExpiresAt: now.Add(15 * time.Second).Format(time.RFC3339),
		SourceToken: source, SlotToken: slots}
	data, err := json.Marshal(command)
	if err != nil {
		return "", err
	}
	if err := p.AudioNATS.Publish("audio."+nodeID+".cmd", data); err != nil {
		return "", err
	}
	if err := p.AudioNATS.FlushWithContext(ctx); err != nil {
		return "", err
	}
	return subscriber, nil
}

func (k LiveKitKey) audioToken(room, identity string, publish, subscribe, data, hidden bool, now time.Time) (string, error) {
	claims := jwt.MapClaims{
		"iss": k.APIKey,
		"sub": identity,
		"nbf": now.Unix(),
		"exp": now.Add(time.Minute).Unix(),
		"video": jwt.MapClaims{
			"room": room, "roomJoin": true,
			"canPublish": publish, "canSubscribe": subscribe,
			"canPublishData": data, "hidden": hidden,
		},
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(k.Secret)
}
