package rtc

import (
	"encoding/json"

	"google.golang.org/protobuf/proto"

	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/protocol/livekit"
)

// Только уже подключённая сессия получает метаданные при resume.
func (r *room) subscriber(local types.LocalParticipant) *ParticipantImpl {
	p, ok := local.(*ParticipantImpl)
	if r == nil || !ok {
		return nil
	}
	var subscriber *ParticipantImpl
	r.dispatch(func() {
		if _, ok := r.outputs[p]; ok && p.CanSubscribe() {
			subscriber = p
		}
	})
	return subscriber
}

// SID виртуальных треков не передаём в SubscriptionManager.
func (r *room) isSlot(sid string) bool {
	if r == nil {
		return false
	}
	for _, track := range r.publisher.Tracks {
		if track.Sid == sid {
			return true
		}
	}
	return false
}

// ACTIVE, открытие reliable и resume могут приходить в разном порядке.
func (r *room) sendMap(p *ParticipantImpl) {
	r.dispatch(func() { r.writeMap(p) })
}

// Вызывается только внутри цикла, после публикации маршрутов.
func (r *room) writeMap(p *ParticipantImpl) {
	if _, ok := r.outputs[p]; !ok || !p.CanSubscribe() || p.State() != livekit.ParticipantInfo_ACTIVE || p.IsClosed() {
		return
	}
	p.reliableDataInfo.joiningMessageLock.Lock()
	ready := p.reliableDataInfo.canWriteReliable
	p.reliableDataInfo.joiningMessageLock.Unlock()
	if !ready {
		return
	}

	var message struct {
		Sources [slotCount]string `json:"sources"`
	}
	self := string(p.Identity())
	for i := range message.Sources {
		if in := r.source(i, self); in != nil {
			message.Sources[i] = in.author
		}
	}
	data, _ := json.Marshal(message)
	pub := r.publisher
	topic := "audio.slots"
	dp := &livekit.DataPacket{
		Kind: livekit.DataPacket_RELIABLE, ParticipantIdentity: pub.Identity, ParticipantSid: pub.Sid,
		Value: &livekit.DataPacket_User{User: &livekit.UserPacket{
			ParticipantIdentity: pub.Identity, ParticipantSid: pub.Sid, Topic: &topic, Payload: data,
		}},
	}
	raw, err := proto.Marshal(dp)
	if err == nil {
		// Личная карта не попадает в кэш повторной доставки комнаты.
		err = p.SendDataMessage(dp.Kind, raw, livekit.ParticipantID(pub.Sid), 0)
	}
	if err != nil {
		p.GetLogger().Warnw("could not send audio slot map", err)
	}
}
