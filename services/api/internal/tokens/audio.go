package tokens

import (
	"context"
	"errors"

	"dipl/api/internal/identifier"
	"dipl/api/internal/meetings"

	"github.com/nats-io/nats.go"
)

// CorePublisher delivers session-bound native audio grant requests.
type CorePublisher interface {
	IsConnected() bool
	RequestWithContext(context.Context, string, []byte) (*nats.Msg, error)
}

// Audio authorizes listening on the same SFU as the last join.
// The handler checks that assignment under its meeting lock; keys are operator-owned.
func (p Placement) Audio(ctx context.Context, nodeID, meetingID, userID, participantSID string) (meetings.AudioPermission, error) {
	if err := ctx.Err(); err != nil {
		return meetings.AudioPermission{}, err
	}
	key, ok := p.Keys[nodeID]
	if !ok || key.APIKey == "" || len(key.Secret) == 0 || !identifier.Valid(nodeID) ||
		!identifier.Valid(meetingID) || !identifier.Valid(userID) || p.AudioNATS == nil ||
		!p.AudioNATS.IsConnected() {
		return meetings.AudioPermission{}, errors.New("audio dependency unavailable")
	}
	if !meetings.ValidParticipantSID(participantSID) {
		return meetings.AudioPermission{}, errors.New("invalid participant SID")
	}
	return p.nativeAudio(ctx, nodeID, meetingID, userID, participantSID)
}
