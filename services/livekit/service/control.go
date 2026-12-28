package service

import (
	"context"

	"github.com/pkg/errors"

	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/livekit-server/pkg/rtc"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
)

func (r *RoomManager) installControlRoomFactory() {
	rtc.SetControlRoomFactory(func(ctx context.Context, name string) (func(), error) {
		room, err := r.getOrCreateRoom(ctx, &livekit.CreateRoomRequest{Name: name})
		if err != nil {
			return nil, err
		}
		return room.Release, nil
	})
}

// Keep duplicate joins serialized from participant lookup through Room.Join.
// Until Join succeeds, both an early return and transport close cancel admission.
type controlAdmission struct {
	unlock func()
	cancel func()
}

func (a *controlAdmission) begin(ctx context.Context, room *rtc.Room, pi *routing.ParticipantInit, sid livekit.ParticipantID) (types.LocalParticipant, error) {
	if pi.Grants == nil || pi.Grants.Attributes["vks_join_id"] == "" {
		return room.GetParticipant(pi.Identity), nil
	}

	a.unlock = room.LockControlAdmission()
	participant := room.GetParticipant(pi.Identity)
	join := pi.Grants.Attributes["vks_join_id"]
	if pi.Reconnect && participant != nil {
		// A failed resume must not retire an already live transport registration.
		if pi.ID != participant.ID() || participant.ClaimGrants().Attributes["vks_join_id"] != join {
			return nil, errors.New("stale_session")
		}
		sid = participant.ID()
	} else {
		meeting, user := string(room.Name()), string(pi.Identity)
		a.cancel = func() { rtc.CancelControlAdmission(meeting, user, string(sid)) }
	}
	return participant, rtc.AdmitControl(ctx, string(room.Name()), string(pi.Identity), join, string(sid))
}

func (a *controlAdmission) finish() {
	if a.cancel != nil {
		a.cancel()
	}
	if a.unlock != nil {
		a.unlock()
	}
}

func (a *controlAdmission) onClose(participant types.LocalParticipant) {
	if cancel := a.cancel; cancel != nil {
		participant.AddOnClose("vks:admission", func(types.LocalParticipant) { cancel() })
	}
}

func refreshTokenGrants(grants *auth.ClaimGrants) *auth.ClaimGrants {
	if grants.Attributes["vks_join_id"] != "" {
		grants = grants.Clone()
		grants.Video.SetCanPublish(false)
		grants.Video.SetCanPublishSources(nil)
	}
	return grants
}
