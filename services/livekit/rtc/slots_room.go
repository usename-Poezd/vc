package rtc

import (
	"sync"

	"github.com/livekit/protocol/codecs/mime"
	"github.com/pion/sdp/v3"

	"github.com/livekit/livekit-server/pkg/audio"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/sfu"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/protocol/livekit"
)

var audioSlotsEnabled bool

// EnableAudioSlots is called before the server creates any rooms.
func EnableAudioSlots() {
	audioSlotsEnabled = true
}

type slotRoom struct {
	router *audio.Room
	inputs sync.Map // types.MediaTrack -> *audio.Source; publications can reuse a SID
}

func newSlotRoom(room *Room) *slotRoom {
	if !audioSlotsEnabled || !validID(string(room.Name())) {
		return nil
	}
	return &slotRoom{router: audio.NewRoom()}
}

func (r *slotRoom) close() {
	r.router.Close()
}

func (r *slotRoom) publish(p types.Participant, track types.MediaTrack) {
	if track.Kind() != livekit.TrackType_AUDIO || track.Source() != livekit.TrackSource_MICROPHONE {
		return
	}
	user := string(p.Identity())
	remote := isBridgeIdentity(user)
	if remote {
		user = track.Name()
	}
	if !validID(user) {
		return
	}
	// Receiver unwraps the DummyReceiver installed for a potential codec.
	mt, ok := track.(*MediaTrack)
	if !ok || mt.IsEncrypted() || !mt.IsOpen() {
		return
	}
	wr, ok := mt.Receiver(mime.MimeTypeOpus).(*sfu.WebRTCReceiver)
	if !ok {
		return
	}
	var levelID uint8
	for _, ext := range wr.HeaderExtensions() {
		if ext.URI == sdp.AudioLevelURI {
			levelID = uint8(ext.ID)
		}
	}
	src := r.router.AddSource(user, !remote, func(self string) bool {
		return !p.IsClosed() && !track.IsMuted() && !wr.IsClosed() && p.HasPermission(track.ID(), livekit.ParticipantIdentity(self))
	})
	r.inputs.Store(track, src)
	r.update(track)
	tap := func(pkt *buffer.ExtPacket) {
		if pkt.IsOutOfOrder || track.IsMuted() || p.IsClosed() {
			return
		}
		src.Push(pkt.Packet, levelID)
	}
	wr.AudioTap.Store(&tap)
	detach := func(bool) {
		wr.AudioTap.CompareAndSwap(&tap, nil)
		r.inputs.Delete(track)
		src.Close()
	}
	track.AddOnClose(detach)
	if !track.IsOpen() {
		detach(false)
	}
}

func (r *slotRoom) update(track types.MediaTrack) {
	if v, ok := r.inputs.Load(track); ok {
		v.(*audio.Source).Mute(track.IsMuted())
	}
}
