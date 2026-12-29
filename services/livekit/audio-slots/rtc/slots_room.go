package rtc

import (
	"strconv"
	"sync/atomic"
	"time"

	"github.com/pion/sdp/v3"
	"github.com/pion/webrtc/v4"

	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/sfu"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/protocol/codecs/mime"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/utils"
	"github.com/livekit/protocol/utils/guid"
)

const (
	slotCount     = 5
	routeInterval = 20 * time.Millisecond
	onsetDelay    = 120 * time.Millisecond
)

// Цикл событий владеет состоянием комнаты. RTP читает неизменяемый снимок.
type room struct {
	publisher *livekit.ParticipantInfo

	inputs  map[string]*input
	outputs map[*ParticipantImpl][slotCount]*output
	slots   [slotCount + 1]*input

	routing atomic.Pointer[map[*input][]*output]
	events  chan event
}

var slotsEnabled bool

// EnableAudioSlots вызывается до создания комнат.
func EnableAudioSlots() {
	slotsEnabled = true
}

func newRoom(upstream *Room) *room {
	if !slotsEnabled || !validID(string(upstream.Name())) {
		return nil
	}
	return newRoomState(routeInterval)
}

// serviceParticipant оставляет Bridge и Recorder обычные подписки на исходный RTP.
func serviceParticipant(p types.LocalParticipant) bool {
	return isBridgeIdentity(string(p.Identity())) || p.IsRecorder()
}

func newRoomState(interval time.Duration) *room {
	r := &room{
		publisher: newSlotPublisher(),
		inputs:    make(map[string]*input),
		outputs:   make(map[*ParticipantImpl][slotCount]*output),
		events:    make(chan event),
	}
	r.routing.Store(new(map[*input][]*output))
	go r.run(interval)
	return r
}

// Метаданные общие для всех JoinResponse и resume. После создания не меняются.
func newSlotPublisher() *livekit.ParticipantInfo {
	pub := &livekit.ParticipantInfo{
		Sid: guid.New(utils.ParticipantPrefix), Identity: "audio:slots", State: livekit.ParticipantInfo_ACTIVE,
		Version: 1, IsPublisher: true, JoinedAt: time.Now().Unix(),
		Permission: &livekit.ParticipantPermission{CanPublish: true, CanPublishData: true},
		Tracks:     make([]*livekit.TrackInfo, slotCount),
	}
	for i := range pub.Tracks {
		pub.Tracks[i] = &livekit.TrackInfo{
			Sid: guid.New(utils.TrackPrefix + "AM"), Name: "slot:" + strconv.Itoa(i),
			Source: livekit.TrackSource_MICROPHONE, Type: livekit.TrackType_AUDIO,
			MimeType: webrtc.MimeTypeOpus, DisableRed: true,
		}
	}
	return pub
}

// Пакет принадлежит LiveKit до возврата из AudioTap.
func (r *room) processPacket(in *input, pkt *buffer.ExtPacket, levelID uint8) {
	duration, ok := in.accept(pkt, levelID)
	if !ok {
		return
	}
	for _, out := range (*r.routing.Load())[in] {
		out.forward(pkt, duration)
	}
}

func (r *room) shutdown() {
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
}

// join вызывается до SendJoinResponse. При ошибке RoomManager закрывает сессию.
func (r *room) join(local types.LocalParticipant, response *livekit.JoinResponse) error {
	p, ok := local.(*ParticipantImpl)
	if r == nil || !ok || !validID(string(p.Identity())) || p.IsRecorder() || !p.CanSubscribe() {
		return nil
	}

	var outs [slotCount]*output
	for i, info := range r.publisher.Tracks {
		stream := PackStreamID(livekit.ParticipantID(r.publisher.Sid), livekit.TrackID(info.Sid))
		out, err := newSlotOutput(info.Sid, stream, p.GetLogger())
		if err != nil {
			return err
		}
		if err := addSlotOutput(p, out); err != nil {
			out.stats.Stop()
			return err
		}
		outs[i] = out
	}
	if !r.dispatch(func() {
		r.outputs[p] = outs
		r.publishRouting()
		r.writeMap(p)
	}) {
		return ErrRoomClosed
	}
	p.AddOnClose("audio:slots", func(types.LocalParticipant) { r.leave(p) })
	response.OtherParticipants = append(response.OtherParticipants, r.publisher)
	return nil
}

func (r *room) leave(p *ParticipantImpl) {
	r.dispatch(func() {
		if _, ok := r.outputs[p]; ok {
			delete(r.outputs, p)
			r.publishRouting()
		}
	})
}

func (r *room) removeInput(in *input) {
	if r.inputs[in.author] == in {
		delete(r.inputs, in.author)
		r.rebuild(time.Now())
	}
}

// Только доверенный Bridge может передать ID автора в имени микрофона.
func (r *room) publish(p types.Participant, track types.MediaTrack) {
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
		r.dispatch(func() { r.publishTrack(p, mt, author, bridge) })
	}
}

func (r *room) publishTrack(p types.Participant, mt *MediaTrack, author string, bridge bool) {
	previous := r.inputs[author]
	if previous != nil && previous.track == mt {
		if mt.IsMuted() {
			previous.voice.reset()
			r.rebuild(time.Now())
		}
		return
	}
	if bridge && previous != nil && !isBridgeIdentity(string(previous.track.PublisherIdentity())) {
		return
	}

	// Старый receiver сохраняет AudioTap до закрытия. Так повторное уведомление
	// о старом треке не вытеснит новую публикацию.
	wr, ok := mt.Receiver(mime.MimeTypeOpus).(*sfu.WebRTCReceiver)
	if !ok || wr.AudioTap.Load() != nil || !mt.IsOpen() || p.IsClosed() {
		return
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
	if previous != nil {
		r.rebuild(time.Now())
	}

	tap := func(pkt *buffer.ExtPacket) {
		if !p.IsClosed() {
			r.processPacket(in, pkt, levelID)
		}
	}
	wr.AudioTap.Store(&tap)
	mt.AddOnClose(func(bool) {
		wr.AudioTap.CompareAndSwap(&tap, nil)
		r.dispatch(func() { r.removeInput(in) })
	})
	// AddOnClose не вызывает обработчик, если закрытие уже завершилось.
	if !mt.IsOpen() {
		wr.AudioTap.CompareAndSwap(&tap, nil)
		r.removeInput(in)
	}
}
