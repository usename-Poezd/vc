package service

import (
	"context"

	"github.com/pkg/errors"

	"github.com/livekit/livekit-server/pkg/roomcontrol"
	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/livekit-server/pkg/rtc"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
)

// Keep duplicate joins serialized from participant lookup through Room.Join.
// A resume never acquires cancellation ownership of the live registration.
type controlAdmission struct {
	unlock   func()
	session  *roomcontrol.LocalSession
	rollback bool
}

func (a *controlAdmission) begin(ctx context.Context, room *rtc.Room, pi *routing.ParticipantInit, sid livekit.ParticipantID) (types.LocalParticipant, error) {
	if pi.Grants == nil || pi.Grants.Attributes["vks_join_id"] == "" {
		return room.GetParticipant(pi.Identity), nil
	}

	a.unlock = room.LockControlAdmission()
	participant := room.GetParticipant(pi.Identity)
	join := pi.Grants.Attributes["vks_join_id"]
	if pi.Reconnect && participant != nil {
		if pi.ID != participant.ID() || participant.ClaimGrants().Attributes["vks_join_id"] != join {
			return nil, errors.New("stale_session")
		}
		sid = participant.ID()
	} else {
		a.rollback = true
	}
	var err error
	a.session, err = room.AdmitControl(ctx, string(pi.Identity), join, string(sid), pi.Grants.Attributes["vks_bridge_session"])
	return participant, err
}

func (a *controlAdmission) finish() {
	if a.rollback && a.session != nil {
		a.session.Close()
	}
	if a.unlock != nil {
		a.unlock()
	}
}

func (a *controlAdmission) onClose(room *rtc.Room, participant types.LocalParticipant) bool {
	return room.BindControlParticipant(participant, a.session)
}

func (a *controlAdmission) transfer(participant types.LocalParticipant) bool {
	if participant.IsClosed() || a.session != nil && !a.session.Live() {
		return false
	}
	a.rollback = false
	return true
}

func refreshTokenGrants(grants *auth.ClaimGrants) *auth.ClaimGrants {
	if grants.Attributes["vks_join_id"] != "" {
		grants = grants.Clone()
		grants.Video.SetCanPublish(false)
		grants.Video.SetCanPublishSources(nil)
	}
	return grants
}
