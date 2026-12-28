package rtc

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	top5 "github.com/livekit/livekit-server/pkg/top5"
	"github.com/livekit/protocol/livekit"
	"google.golang.org/protobuf/proto"
)

// SetControlRoomFactory is installed by RoomManager, after its dependencies are
// ready. The release function retains the actual Origin room during admission.
func SetControlRoomFactory(ensure func(context.Context, string) (func(), error)) {
	if slotBus != nil {
		slotBus.SetRoomFactory(ensure)
	}
}

// LockControlAdmission retains this room's duplicate fence through Room.Join,
// independently of the RTC room lock; admission performs network operations.
func (r *Room) LockControlAdmission() func() {
	r.controlJoinMu.Lock()
	return r.controlJoinMu.Unlock
}
func CancelControlAdmission(meeting, user, sid string) {
	if slotBus != nil {
		slotBus.CancelAdmission(meeting, user, sid)
	}
}
func AdmitControl(ctx context.Context, meeting, user, join, sid string) error {
	if slotBus == nil {
		return errors.New("room authority unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return slotBus.Admit(ctx, meeting, user, join, sid)
}
func (r *Room) hasRemoteControlParticipants() bool {
	return r.slots != nil && slotBus.HasRemote(string(r.Name()))
}

// Reserved control packets are consumed before CanPublishData. No client
// supplied identity or SID is used for authorization; this transport owns both.
func (p *ParticipantImpl) interceptControl(kind livekit.DataPacket_Kind, dp *livekit.DataPacket) bool {
	packet := dp.GetUser()
	if packet == nil || packet.GetTopic() != "vks.control.request.v1" {
		return false
	}
	if kind != livekit.DataPacket_RELIABLE || slotService(p) || p.ClaimGrants().Attributes["vks_join_id"] == "" {
		return true
	}
	s := p.slots.Load()
	if s == nil {
		return true
	}
	s.mu.Lock()
	control := s.permissions
	s.mu.Unlock()
	if control != nil && len(packet.Payload) <= 4096 {
		control.SubmitControl(packet.Payload)
	}
	return true
}
func (s *slotSession) sendControl(snapshot top5.ControlSnapshot) {
	if s.owner.IsClosed() {
		return
	}
	data, err := marshalControl(snapshot)
	if err != nil {
		return
	}
	topic := "vks.control.state.v1"
	dp := &livekit.DataPacket{Kind: livekit.DataPacket_RELIABLE, ParticipantIdentity: "vks:control", Value: &livekit.DataPacket_User{User: &livekit.UserPacket{ParticipantIdentity: "vks:control", Topic: &topic, Payload: data}}}
	raw, err := proto.Marshal(dp)
	if err == nil {
		_ = s.owner.SendDataMessage(dp.Kind, raw, "", 0)
	}
}

func marshalControl(snapshot top5.ControlSnapshot) ([]byte, error) {
	data, err := json.Marshal(snapshot)
	if err != nil || len(data) <= 65536 || snapshot.Participation == nil || len(snapshot.Participation.DisplayNames) == 0 {
		return data, err
	}
	// Names are optional labels. Keep the authoritative snapshot (including
	// LocalSession.last) intact, and preserve the complete roster and controls.
	participation := *snapshot.Participation
	participation.DisplayNames = nil
	snapshot.Participation = &participation
	return json.Marshal(snapshot)
}
