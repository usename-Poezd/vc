package rtc

import (
	"strings"
	"sync"

	"github.com/pion/sdp/v3"

	"github.com/livekit/livekit-server/pkg/audio"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/sfu"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/protocol/codecs/mime"
	"github.com/livekit/protocol/livekit"
)

var audioSlotsEnabled bool

// EnableAudioSlots вызывается до создания комнат.
func EnableAudioSlots() {
	audioSlotsEnabled = true
}

// slotRoom связывает LiveKit MediaTrack с независимым аудиороутером комнаты.
type slotRoom struct {
	router *audio.Room
	mu     sync.Mutex
	inputs map[*MediaTrack]*audio.Source
}

// newSlotRoom вызывается после создания RoomTrackManager.
func newSlotRoom(room *Room) *slotRoom {
	if !audioSlotsEnabled || !validID(string(room.Name())) {
		return nil
	}
	return &slotRoom{router: audio.NewRoom()}
}

// serviceParticipant оставляет Bridge и Recorder обычные подписки на исходный RTP.
func serviceParticipant(p types.LocalParticipant) bool {
	id := string(p.Identity())
	return isBridgeIdentity(id) || p.IsRecorder() && strings.HasPrefix(id, "recorder:")
}

// publish вызывается при публикации и изменении трека.
// Для каждого подходящего микрофона устанавливает tap в SFU receiver.
func (r *slotRoom) publish(p types.Participant, track types.MediaTrack) {
	mt, ok := track.(*MediaTrack)
	if !ok || mt.Kind() != livekit.TrackType_AUDIO || mt.Source() != livekit.TrackSource_MICROPHONE || mt.IsEncrypted() {
		return
	}

	user := string(p.Identity())
	if isBridgeIdentity(user) {
		// Только доверенный Bridge может передать ID автора в имени микрофона.
		user = mt.Name()
	}
	if !validID(user) {
		return
	}

	// При миграции один и тот же объект трека могут объявить дважды.
	// SID не подходит как ключ: его может повторить следующая публикация.
	r.mu.Lock()
	defer r.mu.Unlock()

	if src := r.inputs[mt]; src != nil {
		src.Mute(mt.IsMuted())
		return
	}

	// Новый Source создаём только для открытого Opus receiver.
	wr, ok := mt.Receiver(mime.MimeTypeOpus).(*sfu.WebRTCReceiver)
	if !ok || !mt.IsOpen() || p.IsClosed() {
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

	// Разрешение проверяется на актуальном треке и участнике, не по кэшу.
	src := r.router.AddSource(user, func(self string) bool {
		return !p.IsClosed() && !mt.IsMuted() && !wr.IsClosed() && p.HasPermission(mt.ID(), livekit.ParticipantIdentity(self))
	})
	src.Mute(mt.IsMuted())

	// ReceiverBase вызывает tap синхронно перед стандартной рассылкой RTP.
	tap := func(pkt *buffer.ExtPacket) {
		if !pkt.IsOutOfOrder && !mt.IsMuted() && !p.IsClosed() {
			src.Push(pkt.Packet, levelID, pkt.ExtSequenceNumber, pkt.ExtTimestamp, pkt.StreamGeneration)
		}
	}

	if r.inputs == nil {
		r.inputs = make(map[*MediaTrack]*audio.Source)
	}
	r.inputs[mt] = src
	wr.AudioTap.Store(&tap)

	// При закрытии снимаем именно свой tap и исключаем Source из маршрутов.
	detach := func() {
		wr.AudioTap.CompareAndSwap(&tap, nil)
		delete(r.inputs, mt)
		src.Close()
	}
	mt.AddOnClose(func(bool) {
		r.mu.Lock()
		detach()
		r.mu.Unlock()
	})
	// AddOnClose не вызывает обработчик, если закрытие уже завершилось.
	if !mt.IsOpen() {
		detach()
	}
}
