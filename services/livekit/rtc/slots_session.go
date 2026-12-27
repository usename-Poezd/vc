package rtc

import (
	"encoding/json"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
	"google.golang.org/protobuf/proto"

	"github.com/livekit/livekit-server/pkg/rtc/types"
	top5 "github.com/livekit/livekit-server/pkg/top5"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/utils"
	"github.com/livekit/protocol/utils/guid"
)

// Private to one transport. Nothing below is inserted in Room.participants,
// RoomTrackManager or the normal subscription resolver.
type slotSession struct {
	owner                *ParticipantImpl
	meeting              string
	publisher            *livekit.ParticipantInfo
	listener             *top5.Listener
	tracks               [5]*slotTrack
	mu                   sync.Mutex
	permissionOnce       sync.Once
	permissions          *top5.PermissionSession
	subscribed, disabled [5]bool
}

func sessionFor(participant types.LocalParticipant) *slotSession {
	if p, ok := participant.(*ParticipantImpl); ok {
		return p.slots.Load()
	}
	return nil
}

func (r *slotRoom) join(participant types.LocalParticipant, auto bool, response *livekit.JoinResponse) error {
	if r == nil || !top5.ValidID(string(participant.Identity())) || !participant.CanSubscribe() {
		return nil
	}
	p := participant.(*ParticipantImpl)
	pub := &livekit.ParticipantInfo{
		Sid: guid.New(utils.ParticipantPrefix), Identity: "audio:slots", State: livekit.ParticipantInfo_ACTIVE,
		Version: 1, IsPublisher: true, JoinedAt: time.Now().Unix(),
		Permission: &livekit.ParticipantPermission{CanPublish: true, CanPublishData: true},
	}
	s := &slotSession{owner: p, publisher: pub, meeting: r.name}
	for i := range s.tracks {
		id := guid.New(utils.TrackPrefix + "AM")
		stream := PackStreamID(livekit.ParticipantID(pub.Sid), livekit.TrackID(id))
		track, err := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{
			MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2,
		}, id, stream)
		if err != nil {
			return err
		}
		s.tracks[i] = &slotTrack{TrackLocalStaticRTP: track, owner: p}
		if _, _, err = p.AddTrackLocal(s.tracks[i], types.AddTrackParams{}); err != nil {
			return err
		}
		pub.Tracks = append(pub.Tracks, &livekit.TrackInfo{
			Sid: id, Name: "slot:" + strconv.Itoa(i), Source: livekit.TrackSource_MICROPHONE,
			Type: livekit.TrackType_AUDIO, MimeType: webrtc.MimeTypeOpus, DisableRed: true,
		})
	}
	s.listener = r.router.AddListener(string(p.Identity()), s.write, s.sendMap)
	if auto {
		for i := range s.tracks {
			s.subscribed[i] = true
			s.listener.Enable(i, true)
		}
	}
	p.slots.Store(s)
	unregister := slotBus.Register(r.name, string(p.Identity()), string(p.ID()), func(issued, expires time.Time) bool {
		return !p.IsClosed() && p.CanSubscribe() && s.listener.Grant(issued, expires)
	})
	p.AddOnClose("audio:slots", func(types.LocalParticipant) {
		p.slots.CompareAndSwap(s, nil)
		s.mu.Lock()
		if s.permissions != nil {
			s.permissions.Close()
		}
		s.mu.Unlock()
		unregister()
		s.listener.Close()
		if n := s.listener.Dropped(); n != 0 {
			p.GetLogger().Warnw("audio slot queue drops", nil, "packets", n)
		}
	})
	response.OtherParticipants = append(response.OtherParticipants, pub)
	return nil
}

func (s *slotSession) write(i int, pkt *rtp.Packet) {
	if s.owner.CanSubscribe() && !s.owner.IsClosed() {
		s.tracks[i].write(pkt)
	}
}

func (s *slotSession) sendMap(sources [5]string) {
	if !s.owner.CanSubscribe() || s.owner.IsClosed() {
		return
	}
	data, _ := json.Marshal(struct {
		Sources [5]string `json:"sources"`
	}{sources})
	topic := "audio.slots"
	pub := s.publisher
	dp := &livekit.DataPacket{
		Kind: livekit.DataPacket_RELIABLE, ParticipantIdentity: pub.Identity, ParticipantSid: pub.Sid,
		Value: &livekit.DataPacket_User{User: &livekit.UserPacket{
			ParticipantIdentity: pub.Identity, ParticipantSid: pub.Sid, Topic: &topic, Payload: data,
		}},
	}
	if raw, err := proto.Marshal(dp); err == nil {
		// Address the transport directly, never the room's replay cache.
		_ = s.owner.SendDataMessage(dp.Kind, raw, livekit.ParticipantID(pub.Sid), 0)
	}
}

// SyncState lists exceptions to autoSubscribe. Restore both axes before the
// regular subscription path reapplies the listed exceptions.
func (s *slotSession) sync(state *livekit.SyncState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, track := range s.publisher.Tracks {
		if sub := state.Subscription; sub != nil {
			listed := slices.Contains(sub.TrackSids, track.Sid)
			for _, pt := range sub.ParticipantTracks {
				listed = listed || slices.Contains(pt.TrackSids, track.Sid)
			}
			s.subscribed[i] = listed == sub.Subscribe
		}
		s.disabled[i] = slices.Contains(state.TrackSidsDisabled, track.Sid)
		s.listener.Enable(i, s.subscribed[i] && !s.disabled[i])
	}
	s.listener.Refresh()
}

func (s *slotSession) update(id livekit.TrackID, subscribe bool, settings *livekit.UpdateTrackSettings) bool {
	if s == nil {
		return false
	}
	for i, track := range s.publisher.Tracks {
		if track.Sid != string(id) {
			continue
		}
		s.mu.Lock()
		if settings != nil {
			s.disabled[i] = settings.Disabled
		} else {
			s.subscribed[i] = subscribe
		}
		s.listener.Enable(i, s.subscribed[i] && !s.disabled[i])
		s.mu.Unlock()
		return true
	}
	return false
}

// Override the embedded manager only for the recipient's own SIDs. Unknown
// SIDs (including another session's) still require a real publication.
func (p *ParticipantImpl) SubscribeToTrack(id livekit.TrackID, synchronous bool) {
	if !p.slots.Load().update(id, true, nil) {
		p.SubscriptionManager.SubscribeToTrack(id, synchronous)
	}
}

func (p *ParticipantImpl) UnsubscribeFromTrack(id livekit.TrackID) {
	if !p.slots.Load().update(id, false, nil) {
		p.SubscriptionManager.UnsubscribeFromTrack(id)
	}
}

func (p *ParticipantImpl) UpdateSubscribedTrackSettings(id livekit.TrackID, settings *livekit.UpdateTrackSettings) {
	if !p.slots.Load().update(id, false, settings) {
		p.SubscriptionManager.UpdateSubscribedTrackSettings(id, settings)
	}
}
