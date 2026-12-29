package rtc

import (
	"encoding/json"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/pion/sdp/v3"
	"github.com/pion/webrtc/v4"
	"google.golang.org/protobuf/proto"

	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/sfu"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/protocol/codecs/mime"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/utils"
	"github.com/livekit/protocol/utils/guid"
)

// Карта интеграции с LiveKit (точки входа извне):
//   cmd/server/main.go:        EnableAudioSlots
//   pkg/rtc/room.go:           newRoom, serviceParticipant, join, subscriber,
//                              isSlot, sendMap, publish, Close
//   pkg/rtc/participant.go:    audioSlots, subscriptionChanged, sendMap, isSlot,
//                              TransportManager.slotReports (в slots_output.go)
//   pkg/sfu/receiver_base.go:  WebRTCReceiver.AudioTap вызывает tap из evPublish
//
// Модель потоков:
//   1. Внешние методы *room отправляют roomEvent через send и ждут завершения обработки.
//   2. Вся мутация состояния *room идет внутри одного цикла run через общий switch.
//   3. Горячий путь RTP в AudioTap читает снимок routing через atomic.Pointer.

// ============================================================================
// Конфигурация, состояние комнаты и события
// ============================================================================

const (
	slotCount     = 5
	routeInterval = 20 * time.Millisecond
	onsetDelay    = 120 * time.Millisecond
)

var slotsEnabled bool

type room struct {
	publisher *livekit.ParticipantInfo

	inputs  map[string]*input
	outputs map[*ParticipantImpl][slotCount]*output
	slots   [slotCount + 1]*input

	routing atomic.Pointer[map[*input][]*output]
	events  chan roomEvent
	done    chan struct{}
}

type eventKind uint8

const (
	evJoin eventKind = iota
	evLeave
	evCheckSubscriber
	evSendMap
	evSubscriptionChanged
	evPublish
	evRemoveInput
	evClose
)

type roomEvent struct {
	kind        eventKind
	done        chan struct{}
	participant *ParticipantImpl
	outputs     [slotCount]*output
	subscribed  *bool
	pub         types.Participant
	track       *MediaTrack
	author      string
	bridge      bool
	input       *input
}

// ============================================================================
// Точки входа из LiveKit
// ============================================================================

// Вызывается из cmd/server/main.go до создания комнат.
func EnableAudioSlots() {
	slotsEnabled = true
}

// Вызывается из Room.NewRoom при создании комнаты.
func newRoom(upstream *Room) *room {
	if !slotsEnabled || !validID(string(upstream.Name())) {
		return nil
	}

	// Метаданные общие для всех JoinResponse и resume. После создания не меняются.
	pub := &livekit.ParticipantInfo{
		Sid:         guid.New(utils.ParticipantPrefix),
		Identity:    "audio:slots",
		State:       livekit.ParticipantInfo_ACTIVE,
		Version:     1,
		IsPublisher: true,
		JoinedAt:    time.Now().Unix(),
		Permission:  &livekit.ParticipantPermission{CanPublish: true, CanPublishData: true},
		Tracks:      make([]*livekit.TrackInfo, slotCount),
	}
	for i := range pub.Tracks {
		pub.Tracks[i] = &livekit.TrackInfo{
			Sid:        guid.New(utils.TrackPrefix + "AM"),
			Name:       "slot:" + strconv.Itoa(i),
			Source:     livekit.TrackSource_MICROPHONE,
			Type:       livekit.TrackType_AUDIO,
			MimeType:   webrtc.MimeTypeOpus,
			DisableRed: true,
		}
	}

	r := &room{
		publisher: pub,
		inputs:    make(map[string]*input),
		outputs:   make(map[*ParticipantImpl][slotCount]*output),
		events:    make(chan roomEvent),
		done:      make(chan struct{}),
	}
	r.routing.Store(new(map[*input][]*output))
	go r.run()
	return r
}

// Вызывается из Room.GetParticipantInfo для исключения Bridge и Recorder из аудиослотов.
// Для них сохраняются обычные подписки на исходный RTP.
func serviceParticipant(p types.LocalParticipant) bool {
	return isBridgeIdentity(string(p.Identity())) || p.IsRecorder()
}

// Вызывается из ParticipantImpl (SetPermission, onPrimaryTransportFullyEstablished, HandleSignalMessage).
func (p *ParticipantImpl) audioSlots() *room {
	if l, ok := p.listener().(*localParticipantListener); ok {
		return l.room.slots
	}
	return nil
}

// Вызывается из Room.Join до SendJoinResponse. При ошибке RoomManager закрывает сессию.
func (r *room) join(local types.LocalParticipant, response *livekit.JoinResponse) error {
	p, ok := local.(*ParticipantImpl)
	if r == nil || !ok || !validID(string(p.Identity())) || p.IsRecorder() || !p.CanSubscribe() {
		return nil
	}

	var outs [slotCount]*output
	for i, info := range r.publisher.Tracks {
		stream := PackStreamID(livekit.ParticipantID(r.publisher.Sid), livekit.TrackID(info.Sid))
		out, err := addSlotOutput(p, info.Sid, stream)
		if err != nil {
			return err
		}
		outs[i] = out
	}
	if !r.send(roomEvent{kind: evJoin, participant: p, outputs: outs}) {
		return ErrRoomClosed
	}

	p.AddOnClose("audio:slots", func(types.LocalParticipant) {
		r.send(roomEvent{kind: evLeave, participant: p})
	})
	response.OtherParticipants = append(response.OtherParticipants, r.publisher)
	return nil
}

// Вызывается из Room.Join (SinglePeerConnection) и Room.ResumeParticipant.
// Только уже подключенная сессия получает метаданные слотов при resume.
func (r *room) subscriber(local types.LocalParticipant) bool {
	p, ok := local.(*ParticipantImpl)
	if r == nil || !ok {
		return false
	}
	var subscribed bool
	r.send(roomEvent{kind: evCheckSubscriber, participant: p, subscribed: &subscribed})
	return subscribed
}

// Вызывается из Room.ResumeParticipant, Room.UpdateSubscriptions и ParticipantImpl.HandleSignalMessage.
// SID виртуальных треков не передаются в SubscriptionManager.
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

// Вызывается из Room.onParticipantStateChanged (ACTIVE), Room.ResumeParticipant
// и ParticipantImpl.onPrimaryTransportFullyEstablished.
// Эти события могут приходить в разном порядке.
func (r *room) sendMap(local types.LocalParticipant) {
	if p, ok := local.(*ParticipantImpl); ok {
		r.send(roomEvent{kind: evSendMap, participant: p})
	}
}

// Вызывается из ParticipantImpl.SetPermission при изменении права CanSubscribe.
func (r *room) subscriptionChanged(p *ParticipantImpl) {
	r.send(roomEvent{kind: evSubscriptionChanged, participant: p})
}

// Вызывается из Room.onTrackPublished и Room.onTrackUpdated.
// Только доверенный Bridge может передать ID автора в имени микрофона.
func (r *room) publish(p types.Participant, track types.MediaTrack) {
	if r == nil {
		return
	}
	mt, ok := track.(*MediaTrack)
	if !ok || mt.Kind() != livekit.TrackType_AUDIO || mt.Source() != livekit.TrackSource_MICROPHONE || mt.IsEncrypted() {
		return
	}
	author := string(p.Identity())
	bridge := isBridgeIdentity(author)
	if bridge {
		author = mt.Name()
	}
	if validID(author) {
		r.send(roomEvent{
			kind:   evPublish,
			pub:    p,
			track:  mt,
			author: author,
			bridge: bridge,
		})
	}
}

// Вызывается из Room.Close при закрытии комнаты.
func (r *room) Close() {
	r.send(roomEvent{kind: evClose})
}

// ============================================================================
// Очередь событий и единый цикл обработки
// ============================================================================

func (r *room) send(ev roomEvent) bool {
	if r == nil {
		return false
	}
	ev.done = make(chan struct{})
	select {
	case r.events <- ev:
		<-ev.done
		return true
	case <-r.done:
		return false
	}
}

func (r *room) run() {
	ticker := time.NewTicker(routeInterval)
	defer ticker.Stop()

	for {
		select {
		case ev := <-r.events:
			switch ev.kind {
			case evJoin:
				r.outputs[ev.participant] = ev.outputs
				r.publishRouting()
				r.writeMap(ev.participant)

			case evLeave:
				if _, ok := r.outputs[ev.participant]; ok {
					delete(r.outputs, ev.participant)
					r.publishRouting()
				}

			case evCheckSubscriber:
				_, ok := r.outputs[ev.participant]
				*ev.subscribed = ok && ev.participant.CanSubscribe()

			case evSendMap:
				r.writeMap(ev.participant)

			case evSubscriptionChanged:
				if _, ok := r.outputs[ev.participant]; ok {
					r.publishRouting()
					r.writeMap(ev.participant)
				}

			case evPublish:
				p, mt, author, bridge := ev.pub, ev.track, ev.author, ev.bridge
				previous := r.inputs[author]
				if previous != nil && previous.track == mt {
					if mt.IsMuted() {
						previous.voice.mu.Lock()
						previous.voice.onset = time.Time{}
						previous.voice.lastVoice = time.Time{}
						previous.voice.lastPacket = time.Time{}
						previous.voice.score = 0
						previous.voice.mu.Unlock()
						r.rebuild(time.Now())
					}
					break
				}
				if bridge && previous != nil && !isBridgeIdentity(string(previous.track.PublisherIdentity())) {
					break
				}

				// Старый receiver сохраняет AudioTap до закрытия. Так повторное уведомление
				// о старом треке не вытеснит новую публикацию.
				wr, ok := mt.Receiver(mime.MimeTypeOpus).(*sfu.WebRTCReceiver)
				if !ok || wr.AudioTap.Load() != nil || !mt.IsOpen() || p.IsClosed() {
					break
				}

				// ID расширения Audio Level согласован отдельно для каждого receiver.
				var levelID uint8
				for _, ext := range wr.HeaderExtensions() {
					if ext.URI == sdp.AudioLevelURI {
						levelID = uint8(ext.ID)
						break
					}
				}

				in := &input{author: author, track: mt}
				r.inputs[author] = in

				// Пакет принадлежит LiveKit до возврата из AudioTap.
				tap := func(pkt *buffer.ExtPacket) {
					if p.IsClosed() {
						return
					}
					if duration, ok := in.accept(pkt, levelID); ok {
						for _, out := range (*r.routing.Load())[in] {
							out.forward(pkt, duration)
						}
					}
				}
				wr.AudioTap.Store(&tap)
				mt.AddOnClose(func(bool) {
					wr.AudioTap.CompareAndSwap(&tap, nil)
					r.send(roomEvent{kind: evRemoveInput, input: in})
				})
				// AddOnClose не вызывает обработчик, если закрытие уже завершилось.
				if !mt.IsOpen() {
					wr.AudioTap.CompareAndSwap(&tap, nil)
					delete(r.inputs, author)
				}
				if previous != nil {
					r.rebuild(time.Now())
				}

			case evRemoveInput:
				if r.inputs[ev.input.author] == ev.input {
					delete(r.inputs, ev.input.author)
					r.rebuild(time.Now())
				}

			case evClose:
				r.routing.Store(new(map[*input][]*output))
				for _, in := range r.inputs {
					if in.track == nil {
						continue
					}
					if wr, ok := in.track.Receiver(mime.MimeTypeOpus).(*sfu.WebRTCReceiver); ok {
						wr.AudioTap.Store(nil)
					}
				}
				clear(r.outputs)
				clear(r.inputs)
				clear(r.slots[:])
				close(r.done)
				close(ev.done)
				return
			}
			close(ev.done)

		case <-ticker.C:
			r.rebuild(time.Now())
		}
	}
}

// ============================================================================
// Пересчет слотов, маршрутизация и отправка карты (вызываются только из run)
// ============================================================================

func (r *room) rebuild(now time.Time) {
	// 1. Отбираем топ-6 активных спикеров: 5 основных слотов и 1 запасной на замену своего голоса.
	type candidate struct {
		input           *input
		score, priority int
	}
	var top [slotCount + 1]candidate
	for _, in := range r.inputs {
		// Цикл комнаты читает оценку речи под тем же мьютексом, что и AudioTap.
		// Только цикл меняет priority и waitSince.
		v := &in.voice
		v.mu.Lock()
		onset, lastVoice, lastPacket, score := v.onset, v.lastVoice, v.lastPacket, v.score
		v.mu.Unlock()

		priority := v.priority
		v.priority = 0
		if lastVoice.IsZero() || now.Sub(lastVoice) >= speechHold {
			continue
		}
		// Автор мог замолчать и снова заговорить между пересчетами.
		if onset.After(v.waitSince) {
			priority, v.waitSince = 0, onset
		}

		c := candidate{input: in, score: int(score + 0.5), priority: priority}
		if priority == 0 {
			// Штраф уменьшается только с приходом новых пакетов речи.
			const penalty = 6
			wait := min(max(lastVoice.Sub(v.waitSince), 0), onsetDelay)
			c.score -= penalty - int(wait/(onsetDelay/penalty))
		} else if lastPacket.After(now) {
			v.waitSince = lastPacket
		} else {
			v.waitSince = now
		}

		for i, old := range top[:] {
			ahead := old.input == nil ||
				c.score > old.score ||
				(c.score == old.score && c.priority > old.priority) ||
				(c.score == old.score && c.priority == old.priority && c.input.author < old.input.author)
			if ahead {
				copy(top[i+1:], top[i:])
				top[i] = c
				break
			}
		}
	}
	for i, c := range top[:] {
		if c.input == nil {
			break
		}
		c.input.voice.priority = len(top) - i
	}

	// 2. Сохраняем номера слотов за теми, кто остался в пятерке, а новичков ставим на свободные места.
	var next [slotCount + 1]*input
	next[slotCount] = top[slotCount].input

	var newcomers [slotCount]*input
	n := 0
	for _, c := range top[:slotCount] {
		if c.input == nil {
			break
		}
		if idx := slices.Index(r.slots[:slotCount], c.input); idx >= 0 {
			next[idx] = c.input
		} else {
			newcomers[n] = c.input
			n++
		}
	}
	free := 0
	for _, in := range newcomers[:n] {
		for next[free] != nil {
			free++
		}
		next[free] = in
	}

	// 3. Публикуем новую раскладку, если состав или порядок слотов изменился.
	if r.slots == next {
		return
	}
	r.slots = next
	r.publishRouting()
	for p := range r.outputs {
		r.writeMap(p)
	}
}

func (r *room) source(i int, self string) *input {
	in := r.slots[i]
	if in != nil && in.author == self {
		return r.slots[slotCount]
	}
	return in
}

// После Store уже начатая рассылка может продолжать читать прежние срезы.
func (r *room) publishRouting() {
	next := make(map[*input][]*output, len(r.slots))
	for p, outs := range r.outputs {
		if !p.CanSubscribe() {
			continue
		}
		self := string(p.Identity())
		for i, out := range outs {
			if in := r.source(i, self); in != nil {
				next[in] = append(next[in], out)
			}
		}
	}
	r.routing.Store(&next)
}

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
		Kind:                livekit.DataPacket_RELIABLE,
		ParticipantIdentity: pub.Identity,
		ParticipantSid:      pub.Sid,
		Value: &livekit.DataPacket_User{
			User: &livekit.UserPacket{
				ParticipantIdentity: pub.Identity,
				ParticipantSid:      pub.Sid,
				Topic:               &topic,
				Payload:             data,
			},
		},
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
