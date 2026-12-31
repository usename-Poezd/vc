package rtc

import (
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	client "github.com/livekit/livekit-server/pkg/roomcontrol/client"
	pb "github.com/livekit/livekit-server/pkg/roomcontrol/control"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
)

const (
	requestTopic    = "vks.control.request.v3"
	stateTopic      = "vks.control.state.v3"
	controlIdentity = "vks:control"
)

var controlSID = regexp.MustCompile(`^PA_[A-Za-z0-9]{1,125}$`)

// У местного участника есть подключение LiveKit, у удалённого есть маршрут через Bridge.
type Participant struct {
	Info  *pb.Participant
	Local *ParticipantImpl
	Via   *Bridge

	// У местного участника ACTIVE может наступить до открытия канала reliable.
	ready    chan struct{}
	out      chan *client.Event
	commands chan *pb.SetPermission
}

// savedState хранит права и состояние руки до until. Явные запреты сохраняются
// до разрешения источника или закрытия комнаты.
type savedState struct {
	info   *pb.Participant
	until  time.Time
	denied uint8 // бит по номеру источника
}

// publicControlAttrs скрывает служебные атрибуты в ParticipantInfo и не меняет исходные данные.
func publicControlAttrs(attrs map[string]string) map[string]string {
	for k := range attrs {
		if strings.HasPrefix(k, "vks_") {
			out := maps.Clone(attrs)
			maps.DeleteFunc(out, func(k, v string) bool { return strings.HasPrefix(k, "vks_") })
			return out
		}
	}

	return attrs
}

// ControlTokenGrants не переносит временные права публикации в обновлённый JWT.
func ControlTokenGrants(local types.LocalParticipant) *auth.ClaimGrants {
	if p, ok := local.(*ParticipantImpl); ok && p.params.Control != nil {
		return p.params.Grants
	}

	return local.ClaimGrants()
}

// Служебные темы не попадают в общую рассылку даже у подключений без Room Control.
func (p *Participant) handleRequest(kind livekit.DataPacket_Kind, u *livekit.UserPacket) bool {
	if u.GetTopic() != requestTopic {
		return u.GetTopic() == stateTopic
	}

	if p == nil || kind != livekit.DataPacket_RELIABLE {
		return true
	}

	r := p.Local.params.Control
	var req client.Request
	if len(u.Payload) > 4096 || proto.Unmarshal(u.Payload, &req) != nil {
		req.Payload = nil
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if p.Local.IsClosed() || r.room.IsClosed() {
		return true
	}

	if r.participants[string(p.Local.Identity())] != p {
		return true
	}

	// Клиент не задаёт автора команды. Обе ссылки берём из текущего состава.
	ref := p.Info.Ref
	var msg pb.Message
	switch v := req.Payload.(type) {
	case *client.Request_SetHand:
		if v.SetHand.Raised == nil {
			break
		}
		msg.Payload = &pb.Message_HandChanged{HandChanged: &pb.HandChanged{Participant: ref, Raised: *v.SetHand.Raised}}

	case *client.Request_SetPermission:
		c := v.SetPermission
		if !validID(c.UserId) || !controlSID.MatchString(c.ParticipantSid) {
			break
		}

		if !p.Info.IsHost {
			r.reply(p, pb.ErrorCode_ERROR_CODE_FORBIDDEN)
			return true
		}

		target := r.participants[c.UserId]
		if target == nil || target.Info.Ref.ParticipantSid != c.ParticipantSid {
			r.reply(p, pb.ErrorCode_ERROR_CODE_STALE_SESSION)
			return true
		}

		msg.Payload = &pb.Message_SetPermission{SetPermission: &pb.SetPermission{
			Actor:   ref,
			Target:  target.Info.Ref,
			Source:  pb.Source(c.Source),
			Allowed: c.Allowed,
		}}
	}

	if r.handle(nil, &msg) != nil {
		r.reply(p, pb.ErrorCode_ERROR_CODE_INVALID_REQUEST)
	}
	return true
}

// applyRights сверяет фактические права и опубликованные треки. SetPermission
// может вернуть false, если нужные права уже действуют.
func (p *Participant) applyRights(perms *pb.Permissions) bool {
	var sources []livekit.TrackSource

	if perms.Microphone {
		sources = append(sources, livekit.TrackSource_MICROPHONE)
	}
	if perms.Camera {
		sources = append(sources, livekit.TrackSource_CAMERA)
	}
	if perms.Screen {
		sources = append(sources, livekit.TrackSource_SCREEN_SHARE)
	}

	want := &livekit.ParticipantPermission{
		CanSubscribe:      true,
		CanPublish:        len(sources) > 0,
		CanPublishSources: sources,
	}
	p.Local.SetPermission(want)

	video := p.Local.ClaimGrants().Video
	if !video.MatchesPermission(want) {
		return false
	}

	for _, track := range p.Local.GetPublishedTracks() {
		if !video.GetCanPublishSource(track.Source()) {
			return false
		}
	}

	return true
}

// setSource меняет право только для указанного источника.
func setSource(perms *pb.Permissions, source pb.Source, allow bool) {
	switch source {
	case pb.Source_SOURCE_CAMERA:
		perms.Camera = allow
	case pb.Source_SOURCE_MICROPHONE:
		perms.Microphone = allow
	case pb.Source_SOURCE_SCREEN:
		perms.Screen = allow
	}
}

// clientPermissions переводит права участника в формат клиентского протокола.
func clientPermissions(v *pb.Permissions) *client.Permissions {
	return &client.Permissions{Camera: v.Camera, Microphone: v.Microphone, Screen: v.Screen}
}

// send не блокирует комнату. При переполнении отключаем только отстающего клиента.
func (p *Participant) send(event *client.Event) {
	select {
	case p.out <- event:
	default:
		go p.Local.Close(true, types.ParticipantCloseReasonDataChannelError, false)
	}
}

// sendRoster делит только клиентские сообщения. Bridge получает состав целиком.
func (p *Participant) sendRoster(rows []*pb.Participant, snapshot bool) {
	self := p.Info.Ref.UserId
	if snapshot {
		slices.SortFunc(rows, func(a, b *pb.Participant) int { return strings.Compare(a.Ref.UserId, b.Ref.UserId) })
	}

	for batch := range slices.Chunk(rows, 16) {
		people := make([]*client.Participant, 0, len(batch))
		for _, m := range batch {
			person := &client.Participant{
				UserId:      m.Ref.UserId,
				DisplayName: m.DisplayName,
				IsHost:      m.IsHost,
				HandRaised:  m.HandRaised,
			}

			// SID и права видят только ведущие и сам участник.
			if p.Info.IsHost || self == person.UserId {
				person.ParticipantSid = m.Ref.ParticipantSid
				person.Permissions = clientPermissions(m.Permissions)
			}
			people = append(people, person)
		}

		if snapshot {
			part := &client.Snapshot{SelfUserId: self, Participants: people, More: len(rows) > len(batch)}
			p.send(&client.Event{Payload: &client.Event_Snapshot{Snapshot: part}})
			rows = rows[len(batch):]
		} else {
			joined := &client.ParticipantsJoined{Participants: people}
			p.send(&client.Event{Payload: &client.Event_ParticipantsJoined{ParticipantsJoined: joined}})
		}
	}
}

// notify оставляет в событии только те поля, которые видит получатель.
func (p *Participant) notify(msg *pb.Message) {
	switch v := msg.Payload.(type) {
	case *pb.Message_ParticipantsJoined:
		p.sendRoster(v.ParticipantsJoined.Participants, false)

	case *pb.Message_ParticipantsLeft:
		for batch := range slices.Chunk(v.ParticipantsLeft.Participants, 16) {
			ids := make([]string, 0, len(batch))
			for _, ref := range batch {
				ids = append(ids, ref.UserId)
			}
			left := &client.ParticipantsLeft{UserIds: ids}
			p.send(&client.Event{Payload: &client.Event_ParticipantsLeft{ParticipantsLeft: left}})
		}

	case *pb.Message_HandChanged:
		e := v.HandChanged
		hand := &client.HandChanged{UserId: e.Participant.UserId, Raised: e.Raised}
		p.send(&client.Event{Payload: &client.Event_HandChanged{HandChanged: hand}})

	case *pb.Message_PermissionsChanged:
		e := v.PermissionsChanged
		if p.Info.IsHost || p.Info.Ref.UserId == e.Target.UserId {
			p.send(&client.Event{Payload: &client.Event_PermissionsChanged{PermissionsChanged: &client.PermissionsChanged{
				UserId:         e.Target.UserId,
				ParticipantSid: e.Target.ParticipantSid,
				Permissions:    clientPermissions(e.Permissions),
			}}})
		}
	}
}

// sendEvents пишет готовые события по порядку, без блокировки комнаты.
func (p *Participant) sendEvents() {
	// Снимок большой комнаты может не поместиться в стартовый буфер LiveKit.
	select {
	case <-p.Local.CloseDone():
		return
	case <-p.ready:
	}

	for {
		select {
		case <-p.Local.CloseDone():
			return

		case event := <-p.out:
			payload, err := proto.Marshal(event)
			if err == nil && len(payload) <= 12288 {
				u := &livekit.UserPacket{ParticipantIdentity: controlIdentity, Topic: proto.String(stateTopic), Payload: payload}
				data, err := proto.Marshal(&livekit.DataPacket{ParticipantIdentity: controlIdentity, Value: &livekit.DataPacket_User{User: u}})
				if err == nil && len(data) <= 16<<10 && p.Local.SendDataMessage(livekit.DataPacket_RELIABLE, data, "", 0) == nil {
					continue
				}
			}

			// После пропуска события у клиента останется неверный состав.
			_ = p.Local.Close(true, types.ParticipantCloseReasonDataChannelError, false)
			return
		}
	}
}
