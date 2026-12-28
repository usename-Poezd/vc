package rtc

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sort"
	"time"

	"github.com/livekit/livekit-server/pkg/roomcontrol"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/protocol/livekit"
	"google.golang.org/protobuf/proto"
)

var controlBus *roomcontrol.Bus

func StartRoomControl() (func(), error) {
	bus, err := roomcontrol.Connect(os.Getenv("NODE_ID"), os.Getenv("NATS_URL"), os.Getenv("NATS_PASSWORD"), os.Getenv("NATS_CA_FILE"))
	if err != nil {
		return nil, err
	}
	controlBus = bus
	return bus.Close, nil
}

func newControlRoom(room *Room) *roomcontrol.Room {
	if controlBus == nil || !validID(string(room.Name())) {
		return nil
	}
	return controlBus.BindRoom(string(room.Name()))
}

func (r *Room) closeControl() {
	if r.control != nil {
		controlBus.UnbindRoom(r.control)
	}
}

// LockControlAdmission retains the duplicate fence through Room.Join without
// holding the RTC room lock during admission's network operations.
func (r *Room) LockControlAdmission() func() {
	r.controlJoinMu.Lock()
	return r.controlJoinMu.Unlock
}

func (r *Room) AdmitControl(ctx context.Context, user, join, sid, bridgeSession string) (*roomcontrol.LocalSession, error) {
	if r.control == nil || r.IsClosed() {
		return nil, errors.New("authority_unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	session, err := r.control.Admit(ctx, user, join, sid, bridgeSession)
	if err != nil {
		return nil, err
	}
	if r.IsClosed() {
		session.Close()
		return nil, errors.New("authority_unavailable")
	}
	return session, nil
}

// BindControlParticipant binds the exact pre-Join transport, not its audio slots.
func (r *Room) BindControlParticipant(participant types.LocalParticipant, session *roomcontrol.LocalSession) bool {
	p, ok := participant.(*ParticipantImpl)
	if !ok {
		return session == nil
	}
	if isBridgeIdentity(string(p.Identity())) {
		return session == nil && r.bindBridgeControl(p)
	}
	if session == nil {
		return p.ClaimGrants().Attributes["vks_join_id"] == ""
	}
	p.controlMu.Lock()
	p.control = session
	p.controlMu.Unlock()
	p.AddOnClose("vks:admission", func(types.LocalParticipant) { session.Close() })
	if p.IsClosed() || r.IsClosed() || !session.Attach(func(allowed roomcontrol.MediaPermissions) bool {
		return p.applyControlPermission(session, allowed)
	}, p.sendControl, func() {
		_ = p.Close(true, types.ParticipantCloseReasonServiceRequestRemoveParticipant, false)
	}) {
		session.Close()
		return false
	}
	return !p.IsClosed() && session.Live()
}

func (p *ParticipantImpl) controlSession() *roomcontrol.LocalSession {
	p.controlMu.Lock()
	defer p.controlMu.Unlock()
	return p.control
}

func (p *ParticipantImpl) activateControl() {
	if session := p.controlSession(); session != nil {
		session.Activate()
	}
}

// Reserved packets are consumed after the ordinary reliable-sequence fence.
// Only the exact managed transport, never packet identity fields, is the actor.
func (p *ParticipantImpl) interceptControl(kind livekit.DataPacket_Kind, dp *livekit.DataPacket) bool {
	packet := dp.GetUser()
	if packet == nil || packet.GetTopic() != "vks.control.request.v2" {
		return false
	}
	if kind == livekit.DataPacket_RELIABLE && !serviceParticipant(p) && p.ClaimGrants().Attributes["vks_join_id"] != "" {
		if session := p.controlSession(); session != nil {
			session.SubmitControl(packet.Payload)
		}
	}
	return true
}

func (p *ParticipantImpl) sendControl(event roomcontrol.ControlEvent) error {
	if p.IsClosed() {
		return errors.New("stale_session")
	}
	return sendControlEvent(event, p.sendControlData)
}

func sendControlEvent(event roomcontrol.ControlEvent, send func([]byte) error) error {
	data, err := marshalControl(event)
	if err != nil {
		return err
	}
	if len(data) <= 65536 {
		return send(data)
	}
	if event.Event != "snapshot" || event.Participation == nil {
		return errors.New("control event too large")
	}
	participation := event.Participation
	// Keep self and role identical in each part, even when self is not in this
	// part's roster. Names have already been omitted before taking this path.
	for start := 0; start < len(participation.Roster); start += 32 {
		end := min(start+32, len(participation.Roster))
		part := *participation
		part.Roster = participation.Roster[start:end]
		part.Count = len(part.Roster)
		part.DisplayNames = nil
		first, last := part.Roster[0], part.Roster[len(part.Roster)-1]
		// All authoritative lists use the same Go string ordering. Their
		// contiguous subranges can be serialized without copying the records.
		lo := sort.Search(len(participation.Hands), func(i int) bool { return participation.Hands[i].User >= first })
		hi := sort.Search(len(participation.Hands), func(i int) bool { return participation.Hands[i].User > last })
		part.Hands = participation.Hands[lo:hi]
		if part.Hands == nil {
			part.Hands = []roomcontrol.Hand{}
		}
		if participation.Participants != nil {
			all := *participation.Participants
			lo := sort.Search(len(all), func(i int) bool { return all[i].User >= first })
			hi := sort.Search(len(all), func(i int) bool { return all[i].User > last })
			participants := all[lo:hi]
			part.Participants = &participants
		}
		frame := event
		frame.Participation = &part
		frame.More = end < len(participation.Roster)
		data, err = marshalControl(frame)
		if err != nil {
			return err
		}
		if len(data) > 65536 {
			return errors.New("control snapshot part too large")
		}
		if err := send(data); err != nil {
			return err
		}
	}
	return nil
}

func (p *ParticipantImpl) sendControlData(data []byte) error {
	topic := "vks.control.state.v2"
	dp := &livekit.DataPacket{Kind: livekit.DataPacket_RELIABLE, ParticipantIdentity: "vks:control", Value: &livekit.DataPacket_User{User: &livekit.UserPacket{ParticipantIdentity: "vks:control", Topic: &topic, Payload: data}}}
	raw, err := proto.Marshal(dp)
	if err != nil {
		return err
	}
	return p.SendDataMessage(dp.Kind, raw, "", 0)
}

func marshalControl(event roomcontrol.ControlEvent) ([]byte, error) {
	data, err := event.JSON()
	if err != nil || len(data) <= 65536 || event.Participation == nil || len(event.Participation.DisplayNames) == 0 {
		return data, err
	}
	// Never mutate the authoritative snapshot while removing optional labels.
	participation := *event.Participation
	participation.DisplayNames = nil
	event.Participation = &participation
	return json.Marshal(event)
}
