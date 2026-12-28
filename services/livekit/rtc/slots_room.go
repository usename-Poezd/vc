package rtc

import (
	"os"
	"strings"
	"sync"

	"github.com/livekit/protocol/codecs/mime"
	"github.com/pion/sdp/v3"

	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/sfu"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	top5 "github.com/livekit/livekit-server/pkg/top5"
	"github.com/livekit/protocol/livekit"
)

// The custom binary starts only with the admission and room authority channel.
var slotBus *top5.Bus

func StartAudioSlots() (func(), error) {
	bus, err := top5.Connect(os.Getenv("NODE_ID"), os.Getenv("NATS_URL"), os.Getenv("NATS_PASSWORD"), os.Getenv("NATS_CA_FILE"))
	if err != nil {
		return nil, err
	}
	slotBus = bus
	return bus.Close, nil
}

type slotRoom struct {
	name      string
	authority *top5.Authority
	router    *top5.Room
	inputs    sync.Map // types.MediaTrack -> *top5.Source; publications can reuse a SID
}

func newSlotRoom(room *Room) *slotRoom {
	name := string(room.Name())
	if slotBus == nil || !top5.ValidID(name) {
		return nil
	}
	return &slotRoom{name: name, router: top5.NewRoom(), authority: slotBus.BindRoom(name)}
}

func (r *slotRoom) close() {
	slotBus.UnbindRoom(r.name, r.authority)
	r.router.Close()
}

// Colons are reserved by the API, not supplied by a publishing client.
func isBridgeIdentity(id string) bool {
	edge, ok := strings.CutPrefix(id, "bridge:")
	return ok && top5.ValidID(edge)
}

func slotService(p types.LocalParticipant) bool {
	id := string(p.Identity())
	return isBridgeIdentity(id) || p.IsRecorder() && strings.HasPrefix(id, "recorder:")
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
	if !top5.ValidID(user) {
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
		v.(*top5.Source).Mute(track.IsMuted())
	}
}
