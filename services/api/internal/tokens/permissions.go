package tokens

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"dipl/api/internal/identifier"
	"dipl/api/internal/meetings"
)

// ApplyPermissions sends only committed desired state to the confirmed participant node.
func (p Placement) ApplyPermissions(ctx context.Context, snapshot meetings.PermissionSnapshot) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key, ok := p.Keys[snapshot.NodeID]
	now := time.Now()
	if !ok || key.APIKey == "" || len(key.Secret) == 0 || p.AudioNATS == nil || !p.AudioNATS.IsConnected() ||
		snapshot.Version != 1 || !identifier.Valid(snapshot.NodeID) || !identifier.Valid(snapshot.MeetingID) ||
		!identifier.Valid(snapshot.UserID) || !identifier.Valid(snapshot.JoinID) || !meetings.ValidParticipantSID(snapshot.ParticipantSID) ||
		snapshot.Revision < 1 || snapshot.IssuedAt.Location() != time.UTC || snapshot.ExpiresAt.Location() != time.UTC ||
		snapshot.IssuedAt.After(now) || !now.Before(snapshot.ExpiresAt) || snapshot.ExpiresAt.Sub(snapshot.IssuedAt) != 15*time.Second {
		return errors.New("permission dependency or snapshot unavailable")
	}
	data, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	reply, err := p.AudioNATS.RequestWithContext(ctx, "permissions."+snapshot.NodeID+".set", data)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if string(reply.Data) != "ok" {
		return errors.New("permission update not acknowledged")
	}
	return nil
}
