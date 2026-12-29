package service

import (
	"context"
	"os"
	"strings"
	"time"

	"github.com/pkg/errors"

	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/livekit-server/pkg/rtc"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
)

// Pending entries describe actual RTC operations, not API authorization history.
// Inspect and registration share the manager lock, including the expiry check.
type pendingControlJoin struct {
	meeting       livekit.RoomName
	user, session string
}

func (r *RoomManager) beginControlJoin(pi *routing.ParticipantInit) (func(), error) {
	if pi.Identity == "" || pi.Grants == nil {
		return func() {}, nil
	}
	meeting := pi.CreateRoom.GetName()
	attributes := pi.Grants.Attributes
	if strings.HasPrefix(string(pi.Identity), "bridge:") {
		_, _, _, valid := rtc.ControlBridgeClaims(string(pi.Identity), meeting, os.Getenv("NODE_ID"), pi.Grants)
		if !valid {
			return nil, errors.New("invalid_bridge_claims")
		}
		return func() {}, nil
	}
	if pi.Grants.Video != nil && (pi.Grants.Video.Recorder || pi.Grants.GetParticipantKind() != livekit.ParticipantInfo_STANDARD) {
		return func() {}, nil
	}
	if _, err := rtc.ControlClaims(string(pi.Identity), meeting, pi.Grants); err != nil {
		return nil, err
	}
	pending := &pendingControlJoin{livekit.RoomName(meeting), string(pi.Identity), attributes["vks_session_id"]}
	r.lock.Lock()
	defer r.lock.Unlock()
	if pi.TokenExpiresAt.IsZero() || !time.Now().Before(pi.TokenExpiresAt) {
		return nil, errors.New("expired_control_token")
	}
	if r.endedControlRooms[pending.meeting] {
		return nil, errors.New("room_ended")
	}
	if len(r.pendingControlJoins) >= 4096 {
		return nil, errors.New("rtc_busy")
	}
	if r.pendingControlJoins == nil {
		r.pendingControlJoins = make(map[*pendingControlJoin]struct{})
	}
	r.pendingControlJoins[pending] = struct{}{}
	return func() {
		r.lock.Lock()
		delete(r.pendingControlJoins, pending)
		r.lock.Unlock()
	}, nil
}

// Called under r.lock.RLock; no network or room admission round trip occurs.
func (r *RoomManager) validateControlSession(ctx context.Context, room *rtc.Room, pi *routing.ParticipantInit, participant types.LocalParticipant) error {
	if r.endedControlRooms[room.Name()] {
		return errors.New("room_ended")
	}
	return validateControlJoin(ctx, room, pi, participant)
}

func (r *RoomManager) registerControlParticipant(ctx context.Context, room *rtc.Room, participant types.LocalParticipant) error {
	if r.endedControlRooms[room.Name()] {
		return errors.New("room_ended")
	}
	return room.RegisterControlParticipant(ctx, participant)
}

// Validate before the upstream duplicate-identity path can remove a live human.
// A full reconnect is permitted only after the API's exact close barrier.
func validateControlJoin(ctx context.Context, room *rtc.Room, pi *routing.ParticipantInit, participant types.LocalParticipant) error {
	if pi.Grants == nil {
		return errors.New("invalid_control_claims")
	}
	if pi.Grants.Video != nil && (pi.Grants.Video.Recorder || pi.Grants.GetParticipantKind() != 0) {
		return nil
	}
	if strings.HasPrefix(string(pi.Identity), "bridge:") {
		_, _, _, valid := rtc.ControlBridgeClaims(string(pi.Identity), string(room.Name()), os.Getenv("NODE_ID"), pi.Grants)
		if !valid {
			return errors.New("invalid_bridge_claims")
		}
		return nil
	}
	claims, err := rtc.ControlClaims(string(pi.Identity), string(room.Name()), pi.Grants)
	if err != nil {
		return err
	}
	if participant == nil {
		return nil
	}
	if !pi.Reconnect || pi.ID != participant.ID() || participant.ClaimGrants().Attributes["vks_session_id"] != claims.Session {
		return errors.New("stale_session")
	}
	_, err = room.RegisterControl(ctx, claims, string(participant.ID()), pi.Grants.Attributes["vks_bridge_session"])
	return err
}

func refreshTokenGrants(grants *auth.ClaimGrants) *auth.ClaimGrants {
	if grants.Attributes["vks_session_id"] != "" {
		grants = grants.Clone()
		// SetPermission materializes optional metrics and agent permissions,
		// including explicit false values. Mint exactly the API's closed
		// human VideoGrant rather than extending it with RTC-only fields.
		grants.Video = &auth.VideoGrant{Room: grants.Video.Room, RoomJoin: grants.Video.RoomJoin}
		// LiveKit stamps this observation after JWT verification. It belongs
		// to the RTC transport, not to the API's signed session attributes.
		delete(grants.Attributes, livekit.AttrRTCJoinRequestTime)
		grants.Video.SetCanSubscribe(true)
		grants.Video.SetCanPublish(false)
		grants.Video.SetCanPublishData(false)
		grants.Video.SetCanUpdateOwnMetadata(false)
	}
	return grants
}
