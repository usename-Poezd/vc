package rtc

import (
	"context"
	"errors"
	"os"
	"strings"

	"github.com/livekit/livekit-server/pkg/roomcontrol"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	"google.golang.org/protobuf/proto"
)

func newControlRoom(room *Room) *roomcontrol.Room {
	return roomcontrol.NewRoom(os.Getenv("NODE_ID"), string(room.Name()))
}

func (r *Room) closeControl() {
	if r.control != nil {
		r.control.Close()
	}
}

// ControlClaims reads immutable, signed token attributes, never public metadata.
func ControlClaims(user, meeting string, grants *auth.ClaimGrants) (roomcontrol.Claims, error) {
	var claims roomcontrol.Claims
	if grants == nil || grants.Video == nil {
		return claims, errors.New("invalid_control_claims")
	}
	video := grants.Video
	attrs := grants.Attributes
	if !validID(user) || !validID(meeting) || !validID(attrs["vks_session_id"]) ||
		!validID(attrs["vks_root_id"]) || !video.RoomJoin || video.Room != meeting ||
		!video.GetCanSubscribe() || video.GetCanPublish() || video.GetCanPublishData() ||
		video.GetCanUpdateOwnMetadata() || len(video.CanPublishSources) != 0 ||
		video.Hidden || video.Recorder || grants.GetParticipantKind() != livekit.ParticipantInfo_STANDARD {
		return claims, errors.New("invalid_control_claims")
	}
	if err := ControlIncarnation(attrs["vks_root_id"], attrs["vks_root_started_at"]); err != nil {
		return claims, err
	}
	boolean := func(key string) (bool, bool) {
		value := attrs[key]
		return value == "true", value == "true" || value == "false"
	}
	host, hostOK := boolean("vks_is_host")
	microphone, microphoneOK := boolean("vks_default_microphone")
	camera, cameraOK := boolean("vks_default_camera")
	screen, screenOK := boolean("vks_default_screen")
	if !hostOK || !microphoneOK || !cameraOK || !screenOK {
		return claims, errors.New("invalid_control_claims")
	}
	return roomcontrol.Claims{
		User: user, Session: attrs["vks_session_id"], Root: attrs["vks_root_id"],
		DisplayName: grants.Name, Host: host,
		Defaults: roomcontrol.MediaPermissions{Microphone: microphone, Camera: camera, Screen: screen},
	}, nil
}

func (r *Room) RegisterControl(ctx context.Context, claims roomcontrol.Claims, sid, bridgeSession string) (*roomcontrol.LocalSession, error) {
	if r.control == nil || r.IsClosed() {
		return nil, errors.New("room_unavailable")
	}
	return r.control.Register(ctx, claims, sid, bridgeSession)
}

func (r *Room) RegisterControlParticipant(ctx context.Context, participant types.LocalParticipant) error {
	if serviceParticipant(participant) {
		if !r.BindControlParticipant(participant, nil) {
			return errors.New("invalid_service_transport")
		}
		return nil
	}
	claims, err := ControlClaims(string(participant.Identity()), string(r.Name()), participant.ClaimGrants())
	if err != nil {
		return err
	}
	session, err := r.RegisterControl(ctx, claims, string(participant.ID()), participant.ClaimGrants().Attributes["vks_bridge_session"])
	if err != nil {
		return err
	}
	if !r.BindControlParticipant(participant, session) {
		return errors.New("stale_session")
	}
	return nil
}

func (r *Room) InspectControl() []roomcontrol.Transport {
	return r.control.Inspect()
}

func (r *Room) CloseControlTransport(ctx context.Context, user, session, sid string) error {
	return r.control.CloseTransport(ctx, user, session, sid)
}

func (r *Room) EndControl(ctx context.Context) error {
	return r.control.End(ctx)
}

// publicControlAttributes never changes the signed grants used for refresh.
func publicControlAttributes(attributes map[string]string) map[string]string {
	var public map[string]string
	for key, value := range attributes {
		if strings.HasPrefix(key, "vks_") {
			continue
		}
		if public == nil {
			public = make(map[string]string)
		}
		public[key] = value
	}
	return public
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
		return serviceParticipant(p)
	}
	p.controlMu.Lock()
	p.control = session
	p.controlMu.Unlock()
	p.AddOnClose("vks:control", func(types.LocalParticipant) {
		go func() {
			<-p.controlTransportDone
			session.Close()
		}()
	})
	if p.IsClosed() || r.IsClosed() || !session.Attach(func(allowed roomcontrol.MediaPermissions) bool {
		return p.applyControlPermission(session, allowed)
	}, p.sendControl, func() {
		_ = p.Close(true, types.ParticipantCloseReasonServiceRequestRemoveParticipant, false)
		<-p.controlTransportDone
	}) {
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
	if kind == livekit.DataPacket_RELIABLE && !serviceParticipant(p) {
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
	data, err := event.JSON()
	if err != nil {
		return err
	}
	if len(data) > 65536 {
		return errors.New("control event too large")
	}
	return send(data)
}

func (p *ParticipantImpl) sendControlData(data []byte) error {
	topic := "vks.control.state.v2"
	dp := &livekit.DataPacket{Kind: livekit.DataPacket_RELIABLE, ParticipantIdentity: "vks:control", Value: &livekit.DataPacket_User{User: &livekit.UserPacket{ParticipantIdentity: "vks:control", Topic: &topic, Payload: data}}}
	raw, err := proto.Marshal(dp)
	if err != nil {
		return err
	}
	// Control sync is already gated by ACTIVE + Writable in the room FIFO.
	// Unlike ordinary data this must not block a revoke worker indefinitely.
	transport := p.TransportManager.getTransport(true)
	transport.lock.RLock()
	channel := transport.reliableDC
	transport.lock.RUnlock()
	if channel == nil || p.State() != livekit.ParticipantInfo_ACTIVE {
		return ErrDataChannelUnavailable
	}
	return channel.WriteControl(raw, 1<<20)
}
