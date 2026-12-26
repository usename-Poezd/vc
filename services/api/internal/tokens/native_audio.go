package tokens

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"dipl/api/internal/meetings"
)

const audioGrantTimeout = time.Second

type nativeAudioGrant struct {
	Version        int    `json:"version"`
	NodeID         string `json:"node_id"`
	MeetingID      string `json:"meeting_id"`
	UserID         string `json:"user_id"`
	ParticipantSID string `json:"participant_sid"`
	IssuedAt       string `json:"issued_at"`
	ExpiresAt      string `json:"expires_at"`
}

func (p Placement) nativeAudio(ctx context.Context, nodeID, meetingID, userID, participantSID string) (meetings.AudioPermission, error) {
	now := time.Now().UTC().Truncate(time.Second)
	grant := nativeAudioGrant{
		Version: 1, NodeID: nodeID, MeetingID: meetingID, UserID: userID, ParticipantSID: participantSID,
		IssuedAt: now.Format(time.RFC3339), ExpiresAt: now.Add(15 * time.Second).Format(time.RFC3339),
	}
	data, err := json.Marshal(grant)
	if err != nil {
		return meetings.AudioPermission{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, audioGrantTimeout)
	defer cancel()
	reply, err := p.AudioNATS.RequestWithContext(ctx, "audio."+nodeID+".grant", data)
	if err != nil {
		return meetings.AudioPermission{}, err
	}
	if err := ctx.Err(); err != nil {
		return meetings.AudioPermission{}, err
	}
	switch string(reply.Data) {
	case "ok":
		return meetings.AudioPermission{AudioMode: "native", ExpiresAt: grant.ExpiresAt}, nil
	case "denied":
		return meetings.AudioPermission{}, meetings.ErrAudioDenied
	default:
		return meetings.AudioPermission{}, errors.New("invalid audio grant response")
	}
}
