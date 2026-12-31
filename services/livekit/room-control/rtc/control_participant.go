package rtc

import (
	"maps"
	"slices"
	"strings"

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

// У местного участника есть подключение LiveKit, у удалённого — маршрут через Bridge.
type Participant struct {
	Info  *pb.Participant
	Local *ParticipantImpl
	Via   *Bridge
}

// publicControlAttrs скрывает служебные атрибуты в ParticipantInfo, не меняя исходную карту.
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
	if p, ok := local.(*ParticipantImpl); ok && p.params.Grants.Attributes["vks_session_id"] != "" {
		return p.params.Grants
	}
	return local.ClaimGrants()
}

// handleControlPacket перехватывает служебные топики Room Control, чтобы исключить подделку событий.
func handleControlPacket(p *ParticipantImpl, kind livekit.DataPacket_Kind, u *livekit.UserPacket) bool {
	topic := u.GetTopic()
	if topic != requestTopic {
		return topic == stateTopic
	}
	if kind != livekit.DataPacket_RELIABLE {
		return true
	}
	if ctrl := roomControlOf(p.listener()); ctrl != nil {
		ctrl.emit(controlEvent{kind: controlRequest, local: p, data: u.Payload})
	}
	return true
}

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

func (p *Participant) canWriteReliable() bool {
	p.Local.reliableDataInfo.joiningMessageLock.Lock()
	ok := p.Local.reliableDataInfo.canWriteReliable
	p.Local.reliableDataInfo.joiningMessageLock.Unlock()
	return ok
}

func (p *Participant) applyRights(perms *pb.Permissions) {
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

	p.Local.SetPermission(&livekit.ParticipantPermission{
		CanSubscribe:      true,
		CanPublish:        len(sources) > 0,
		CanPublishSources: sources,
	})
}

func (p *Participant) send(event *client.Event) bool {
	if !p.canWriteReliable() {
		return false
	}

	payload, err := proto.Marshal(event)
	if err == nil && len(payload) <= 12288 {
		u := &livekit.UserPacket{ParticipantIdentity: controlIdentity, Topic: proto.String(stateTopic), Payload: payload}
		data, err := proto.Marshal(&livekit.DataPacket{ParticipantIdentity: controlIdentity, Value: &livekit.DataPacket_User{User: u}})
		if err == nil && len(data) <= 16<<10 && p.Local.SendDataMessage(livekit.DataPacket_RELIABLE, data, "", 0) == nil {
			return true
		}
	}

	// После пропуска события у клиента останется неверный состав.
	go p.Local.Close(true, types.ParticipantCloseReasonDataChannelError, false)
	return false
}

func (p *Participant) sendRoster(rows []*pb.Participant, snapshot bool) {
	if snapshot {
		slices.SortFunc(rows, func(a, b *pb.Participant) int { return strings.Compare(a.Ref.UserId, b.Ref.UserId) })
	}

	self := p.Info.Ref.UserId
	left := len(rows)
	for batch := range slices.Chunk(rows, BATCH_SIZE) {
		left -= len(batch)
		people := make([]*client.Participant, 0, len(batch))
		for _, m := range batch {
			person := &client.Participant{
				UserId:      m.Ref.UserId,
				DisplayName: m.DisplayName,
				IsHost:      m.IsHost,
				HandRaised:  m.HandRaised,
			}
			if p.Info.IsHost || self == person.UserId {
				person.ParticipantSid = m.Ref.ParticipantSid
				person.Permissions = &client.Permissions{
					Camera:     m.Permissions.Camera,
					Microphone: m.Permissions.Microphone,
					Screen:     m.Permissions.Screen,
				}
			}
			people = append(people, person)
		}

		var ev *client.Event
		if snapshot {
			ev = &client.Event{Payload: &client.Event_Snapshot{
				Snapshot: &client.Snapshot{SelfUserId: self, Participants: people, More: left > 0},
			}}
		} else {
			ev = &client.Event{Payload: &client.Event_ParticipantsJoined{
				ParticipantsJoined: &client.ParticipantsJoined{Participants: people},
			}}
		}
		if !p.send(ev) {
			return
		}
	}
}

func (p *Participant) notify(msg *pb.Message) {
	switch v := msg.Payload.(type) {
	case *pb.Message_ParticipantsJoined:
		p.sendRoster(v.ParticipantsJoined.Participants, false)

	case *pb.Message_ParticipantsLeft:
		for batch := range slices.Chunk(v.ParticipantsLeft.Participants, BATCH_SIZE) {
			ids := make([]string, 0, len(batch))
			for _, ref := range batch {
				ids = append(ids, ref.UserId)
			}
			if !p.send(&client.Event{Payload: &client.Event_ParticipantsLeft{
				ParticipantsLeft: &client.ParticipantsLeft{UserIds: ids},
			}}) {
				return
			}
		}

	case *pb.Message_HandChanged:
		e := v.HandChanged
		p.send(&client.Event{Payload: &client.Event_HandChanged{
			HandChanged: &client.HandChanged{UserId: e.Participant.UserId, Raised: e.Raised},
		}})

	case *pb.Message_PermissionsChanged:
		e := v.PermissionsChanged
		if p.Info.IsHost || p.Info.Ref.UserId == e.Target.UserId {
			p.send(&client.Event{Payload: &client.Event_PermissionsChanged{
				PermissionsChanged: &client.PermissionsChanged{
					UserId:         e.Target.UserId,
					ParticipantSid: e.Target.ParticipantSid,
					Permissions: &client.Permissions{
						Camera:     e.Permissions.Camera,
						Microphone: e.Permissions.Microphone,
						Screen:     e.Permissions.Screen,
					},
				},
			}})
		}
	}
}
