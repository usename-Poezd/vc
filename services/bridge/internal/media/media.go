// Package media пересылает RTP между Origin и Edge без перекодирования.
package media

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"dipl/bridge/internal/rtpbuf"

	"github.com/go-logr/logr"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/interceptor"
	"github.com/pion/webrtc/v4"
)

var quietSDK sync.Once

var errDisconnected = errors.New("media: SFU connection lost")
var errUpstreamRead = errors.New("media: cannot read upstream RTP")

// RTPReceiver может закрыться раньше, чем сигналинг удалит публикацию из SDK.
// Это окно корреляции двух транспортов, не повтор подключения или чтения.
const unpublishGrace = 2 * time.Second

// Run держит два соединения до отмены или первого сбоя. Автоматическое
// переподключение намеренно не используется: контроллер должен отозвать ready.
// ready вызывается ровно один раз после готовности канала управления, обоих
// транспортов и первого payload каждой немьютированной публикации.
func Run(ctx context.Context, upstreamURL, upstreamToken, edgeURL, edgeToken, instance string, ready func(<-chan struct{})) error {
	if ctx.Err() != nil {
		return nil
	}
	if ready == nil {
		return errors.New("media: ready callback is required")
	}
	// SDK может журналировать сигналинг, URL с access_token и participant identity.
	quietSDK.Do(func() { lksdk.SetLogger(logger.LogRLogger(logr.Discard())) })
	ctx, cancel := context.WithCancel(ctx)
	s := &session{
		ctx: ctx, cancel: cancel, changed: make(chan struct{}, 1), failures: make(chan error, 1),
		tracks: make(map[trackKey]*relay), subscriptions: make(map[trackKey]subscription),
	}
	originFeedback := &feedbackRouter{targets: make(map[uint32]feedbackTarget)}
	edgeFeedback := &feedbackRouter{targets: make(map[uint32]feedbackTarget)}
	s.upstream = lksdk.NewRoom(s.callbacks())
	s.edge = lksdk.NewRoom(s.callbacks())
	s.directions = [2]direction{
		{source: s.upstream, destination: s.edge, feedback: edgeFeedback},
		{source: s.edge, destination: s.upstream, feedback: originFeedback, fromEdge: true},
	}
	joined, joinDone := make(chan struct{}), make(chan struct{})

	// JoinWithToken не принимает context. Эта горутина единолично владеет
	// Join/Disconnect, включая отмену во время ограниченного SDK handshake.
	go func() {
		defer close(joinDone)
		defer s.upstream.Disconnect()
		defer s.edge.Disconnect()
		if err := s.edge.JoinWithToken(edgeURL, edgeToken, lksdk.WithAutoSubscribe(false), lksdk.WithDisableRegionDiscovery(), lksdk.WithInterceptors([]interceptor.Factory{edgeFeedback}), lksdk.WithIncludeDefaultInterceptors(true)); err != nil {
			s.fail(errors.New("media: cannot connect to edge SFU"))
			return
		}
		if ctx.Err() != nil {
			return
		}
		if err := s.upstream.JoinWithToken(upstreamURL, upstreamToken, lksdk.WithAutoSubscribe(false), lksdk.WithDisableRegionDiscovery(), lksdk.WithInterceptors([]interceptor.Factory{originFeedback}), lksdk.WithIncludeDefaultInterceptors(true)); err != nil {
			s.fail(errors.New("media: cannot connect to upstream SFU"))
			return
		}
		s.identity = s.edge.LocalParticipant.Identity()
		if !bridgeIdentity(s.identity) || s.upstream.LocalParticipant.Identity() != s.identity {
			s.fail(errors.New("media: SFU bridge identities do not match"))
			return
		}
		for _, room := range []*lksdk.Room{s.edge, s.upstream} {
			if ctx.Err() != nil {
				return
			}
			if err := room.LocalParticipant.EnsurePublisherConnected(); err != nil {
				s.fail(errors.New("media: cannot connect publisher transport"))
				return
			}
		}
		close(joined)
		<-ctx.Done()
	}()
	var control *roomControl
	defer func() {
		cancel()
		if control != nil {
			control.close()
		}
		for _, r := range s.tracks {
			r.stop()
		}
		<-joinDone
		if control != nil {
			control.workers.Wait()
		}
		s.workers.Wait()
	}()
	select {
	case <-joined:
	case <-ctx.Done():
		return s.failure()
	}
	if ctx.Err() != nil {
		return s.failure()
	}
	for i := range s.directions {
		d := &s.directions[i]
		d.subscriber = d.source.LocalParticipant.GetSubscriberPeerConnection()
		d.publisher = d.destination.LocalParticipant.GetPublisherPeerConnection()
		if d.subscriber == nil || d.publisher == nil {
			return errors.New("media: SFU media transport is unavailable")
		}
	}
	var err error
	control, err = s.openRoomControl(instance)
	if err != nil {
		return err
	}
	// SDK использует OnICEConnectionStateChange; этот hook его не заменяет.
	watch := func(state webrtc.PeerConnectionState) {
		switch state {
		case webrtc.PeerConnectionStateDisconnected, webrtc.PeerConnectionStateFailed, webrtc.PeerConnectionStateClosed:
			s.fail(errDisconnected)
		default:
			s.wake()
		}
	}
	for i := range s.directions {
		d := &s.directions[i]
		d.subscriber.OnConnectionStateChange(watch)
		d.publisher.OnConnectionStateChange(watch)
		watch(d.subscriber.ConnectionState())
		watch(d.publisher.ConnectionState())
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	announced := false
	for {
		if ctx.Err() != nil {
			return s.failure()
		}
		forwarding, err := s.reconcile()
		if err != nil {
			return err
		}
		if s.upstream.ConnectionState() != lksdk.ConnectionStateConnected || s.edge.ConnectionState() != lksdk.ConnectionStateConnected {
			return errDisconnected
		}
		if !announced && forwarding && control.ready.Load() &&
			transportsReady(s.directions[0].subscriber.ConnectionState(), s.directions[1].subscriber.ConnectionState()) &&
			transportsReady(s.directions[0].publisher.ConnectionState(), s.directions[1].publisher.ConnectionState()) && ctx.Err() == nil {
			announced = true
			ready(ctx.Done())
		}
		select {
		case <-ctx.Done():
			return s.failure()
		case <-s.changed:
		case <-ticker.C:
		}
	}
}

type session struct {
	ctx            context.Context
	cancel         context.CancelFunc
	changed        chan struct{}
	failures       chan error
	failOnce       sync.Once
	upstream, edge *lksdk.Room
	identity       string
	directions     [2]direction
	tracks         map[trackKey]*relay
	subscriptions  map[trackKey]subscription
	epoch          uint64
	workers        sync.WaitGroup
}

type direction struct {
	source, destination   *lksdk.Room
	subscriber, publisher *webrtc.PeerConnection
	feedback              *feedbackRouter
	fromEdge              bool
}

type trackKey struct {
	fromEdge bool
	sid      string
}

type subscription struct {
	publication *lksdk.RemoteTrackPublication
	seen        uint64
}

// Алфавит ID совпадает с API; двоеточие зарезервировано для служебных identities.
func validIdentity(identity string) bool {
	if identity == "" || len(identity) > 128 {
		return false
	}
	for i := range len(identity) {
		c := identity[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func userIdentity(identity string) bool {
	return identity != "recorder" && validIdentity(identity)
}

func bridgeIdentity(identity string) bool {
	node, ok := strings.CutPrefix(identity, "bridge:")
	return ok && validIdentity(node)
}

func sourceIdentity(fromEdge bool, self, participant, trackName string) (string, bool) {
	if participant == self {
		return "", false
	}
	if userIdentity(participant) {
		// Имя обычной публикации не является доверенным user_id.
		return participant, true
	}
	if !fromEdge && bridgeIdentity(participant) && userIdentity(trackName) {
		return trackName, true
	}
	// На Edge никакие bridge и служебные источники не поднимаются на Origin.
	return "", false
}

func (s *session) wake() {
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

func (s *session) fail(err error) {
	if s.ctx.Err() != nil {
		return
	}
	s.failOnce.Do(func() {
		s.failures <- err
		s.cancel()
	})
}

func (s *session) failure() error {
	select {
	case err := <-s.failures:
		return err
	default:
		return nil
	}
}

func (s *session) callbacks() *lksdk.RoomCallback {
	cb := lksdk.NewRoomCallback()
	cb.OnDisconnected = func() { s.fail(errDisconnected) }
	cb.OnReconnecting = func() { s.fail(errDisconnected) }
	cb.OnRoomMoved = func(string, string) { s.fail(errDisconnected) }
	cb.OnParticipantConnected = func(*lksdk.RemoteParticipant) { s.wake() }
	cb.OnParticipantDisconnected = func(*lksdk.RemoteParticipant) { s.wake() }
	cb.OnTrackPublished = func(*lksdk.RemoteTrackPublication, *lksdk.RemoteParticipant) { s.wake() }
	cb.OnTrackUnpublished = func(*lksdk.RemoteTrackPublication, *lksdk.RemoteParticipant) { s.wake() }
	cb.OnTrackSubscribed = func(*webrtc.TrackRemote, *lksdk.RemoteTrackPublication, *lksdk.RemoteParticipant) { s.wake() }
	cb.OnTrackUnsubscribed = func(*webrtc.TrackRemote, *lksdk.RemoteTrackPublication, *lksdk.RemoteParticipant) { s.wake() }
	cb.OnTrackMuted = func(lksdk.TrackPublication, lksdk.Participant) { s.wake() }
	cb.OnTrackUnmuted = func(lksdk.TrackPublication, lksdk.Participant) { s.wake() }
	cb.OnTrackSubscriptionFailed = func(string, *lksdk.RemoteParticipant) {
		s.fail(errors.New("media: source track subscription failed"))
	}
	cb.OnLocalTrackUnpublished = func(pub *lksdk.LocalTrackPublication, _ *lksdk.LocalParticipant) {
		if track, ok := pub.TrackLocal().(*localTrack); ok && track.lost.Load() {
			s.fail(errors.New("media: SFU removed a relayed track"))
		}
	}
	return cb
}

// Callback-и только будят цикл. Снимок SDK не теряет publish/unpublish при
// переполнении очереди, а устаревшие callbacks не могут воскресить старый трек.
func (s *session) reconcile() (bool, error) {
	s.epoch++
	now := time.Now()
	forwarding := true
	for i := range s.directions {
		d := &s.directions[i]
		publishing := false
		// LiveKit v1.14.1 допускает 20 pending tracks на издателя.
		// Bind может опередить ICE/DTLS: до подключения SFU ещё не сняла
		// pending. Оставляем место и для предыдущей партии во время смены SDP.
		const publicationWindow = 10
		available := publicationWindow
		for key, r := range s.tracks {
			if key.fromEdge == d.fromEdge && (!r.local.bound.Load() || !r.local.connected()) {
				available--
			}
		}
		for _, participant := range d.source.GetRemoteParticipants() {
			for _, publication := range participant.TrackPublications() {
				pub, ok := publication.(*lksdk.RemoteTrackPublication)
				if !ok {
					continue
				}
				key := trackKey{fromEdge: d.fromEdge, sid: pub.SID()}
				identity, allowed := sourceIdentity(d.fromEdge, s.identity, participant.Identity(), pub.Name())
				if !allowed {
					if sub, ok := s.subscriptions[key]; ok {
						if err := sub.publication.SetSubscribed(false); err != nil {
							return false, errors.New("media: cannot unsubscribe from excluded source")
						}
						delete(s.subscriptions, key)
					}
					continue
				}
				sub := s.subscriptions[key]
				if sub.publication != pub {
					if err := pub.SetSubscribed(true); err != nil {
						return false, errors.New("media: cannot subscribe to source track")
					}
				}
				s.subscriptions[key] = subscription{publication: pub, seen: s.epoch}
				remote := pub.TrackRemote()
				if remote == nil {
					// Muted-трек может не иметь RTPReceiver до первого unmute.
					forwarding = forwarding && pub.IsMuted()
					continue
				}
				publishing = true
				r := s.tracks[key]
				if r != nil && r.remote != remote {
					r.stop()
					delete(s.tracks, key)
					r = nil
				}
				if r == nil {
					if available <= 0 {
						forwarding = false
						continue
					}
					available--
					var err error
					r, err = s.start(d, identity, pub, participant, remote)
					if err != nil {
						return false, err
					}
					s.tracks[key] = r
				}
				r.seen = s.epoch
				r.setMuted(pub.IsMuted())
				ready, err := r.status(now)
				if err != nil {
					return false, err
				}
				forwarding = forwarding && ready
			}
		}
		// Готовность publisher без RTP проверяется вместе с каналом управления.
		if publishing {
			forwarding = forwarding && d.publisher.ConnectionState() == webrtc.PeerConnectionStateConnected
		}
	}
	for sid, r := range s.tracks {
		if r.seen != s.epoch {
			r.stop()
			delete(s.tracks, sid)
		}
	}
	for key, sub := range s.subscriptions {
		if sub.seen != s.epoch {
			delete(s.subscriptions, key)
		}
	}
	return forwarding, nil
}

func transportsReady(upstream, edge webrtc.PeerConnectionState) bool {
	return upstream == webrtc.PeerConnectionStateConnected && edge == webrtc.PeerConnectionStateConnected
}

func publicationReady(published, muted, forwarded bool) bool {
	return published && (muted || forwarded)
}

type relay struct {
	ctx                         context.Context
	cancel                      context.CancelFunc
	remote                      *webrtc.TrackRemote
	local                       *localTrack
	participant                 *lksdk.LocalParticipant
	wake                        func()
	requestKeyframe             func()
	seen                        uint64
	muted, forwarded, published atomic.Bool
	stopOnce                    sync.Once
	mu                          sync.Mutex
	publication                 *lksdk.LocalTrackPublication
	done                        bool
	doneAt                      time.Time
	err                         error
}

func (s *session) start(d *direction, identity string, pub *lksdk.RemoteTrackPublication, participant *lksdk.RemoteParticipant, remote *webrtc.TrackRemote) (*relay, error) {
	info := pub.TrackInfo()
	if info == nil || pub.Receiver() == nil {
		return nil, errors.New("media: upstream publication metadata is unavailable")
	}
	if remote.Kind() == webrtc.RTPCodecTypeVideo {
		if err := pub.SetVideoQuality(livekit.VideoQuality_HIGH); err != nil {
			return nil, errors.New("media: cannot request the highest upstream video layer")
		}
	}
	ctx, cancel := context.WithCancel(s.ctx)
	r := &relay{ctx: ctx, cancel: cancel, remote: remote, participant: d.destination.LocalParticipant, wake: s.wake}
	r.muted.Store(pub.IsMuted())
	r.requestKeyframe = func() {
		if remote.Kind() == webrtc.RTPCodecTypeVideo && ctx.Err() == nil {
			participant.WritePLI(remote.SSRC())
		}
	}
	// При замене receiver прежний PublishTrack ещё может завершаться. CID каждой
	// инкарнации уникален, поэтому поздний ответ SDK не принадлежит новому треку.
	localID := pub.SID() + "_" + strconv.FormatUint(s.epoch, 10)
	local, err := newLocalTrack(remote.Codec().RTPCodecCapability, localID, identity, info, pub.Receiver().GetParameters().HeaderExtensions, d.feedback, r.requestKeyframe, func() bool { return d.publisher.ConnectionState() == webrtc.PeerConnectionStateConnected })
	if err != nil {
		cancel()
		return nil, err
	}
	r.local = local
	s.workers.Add(1)
	go func() {
		defer s.workers.Done()
		err := r.run(publicationOptions(identity, info))
		r.local.stop()
		r.mu.Lock()
		publication := r.publication
		r.mu.Unlock()
		if publication != nil {
			if unpublishErr := r.participant.UnpublishTrack(publication.SID()); unpublishErr != nil && ctx.Err() == nil && err == nil {
				err = errors.New("media: cannot remove relayed publication")
			}
		}
		r.mu.Lock()
		r.done, r.err, r.doneAt = true, err, time.Now()
		r.mu.Unlock()
		s.wake()
	}()
	return r, nil
}

func publicationOptions(identity string, info *livekit.TrackInfo) *lksdk.TrackPublicationOptions {
	stream := strings.TrimPrefix(info.Stream, identity+"/")
	if stream == "" {
		switch info.Source {
		case livekit.TrackSource_SCREEN_SHARE, livekit.TrackSource_SCREEN_SHARE_AUDIO:
			stream = "screen"
		default:
			stream = "camera"
		}
	}
	return &lksdk.TrackPublicationOptions{
		Name: identity, Source: info.Source,
		VideoWidth: int(info.Width), VideoHeight: int(info.Height),
		DisableDTX: info.DisableDtx, Stereo: info.Stereo,
		Stream:     identity + "/" + stream,
		Encryption: info.Encryption, BackupCodecPolicy: info.BackupCodecPolicy,
	}
}

func (r *relay) run(opts *lksdk.TrackPublicationOptions) error {
	publication, err := r.participant.PublishTrack(r.local, opts)
	if err != nil {
		return errors.New("media: cannot publish relayed track")
	}
	r.mu.Lock()
	r.publication = publication
	publication.SetMuted(r.muted.Load())
	r.mu.Unlock()
	if !r.local.configured.Load() {
		return errors.New("media: SDK publication metadata hook is unavailable")
	}
	r.published.Store(true)
	r.wake()
	r.requestKeyframe()
	var buffer rtpbuf.Buffer
	for r.ctx.Err() == nil {
		if err := buffer.Read(r.remote); err != nil {
			if r.ctx.Err() != nil {
				return nil
			}
			return errUpstreamRead
		}
		packet := &buffer.Packet
		written, err := r.local.write(packet, r.muted.Load())
		if err != nil {
			return err
		}
		if written && len(packet.Payload) != 0 && !r.forwarded.Swap(true) {
			r.wake()
		}
	}
	return nil
}

func (r *relay) stop() {
	r.stopOnce.Do(func() {
		r.cancel()
		r.local.stop()
		_ = r.remote.SetReadDeadline(time.Now())
	})
}

func (r *relay) setMuted(muted bool) {
	if r.muted.Swap(muted) == muted {
		return
	}
	if !muted {
		r.forwarded.Store(false)
	}
	r.mu.Lock()
	if r.publication != nil {
		r.publication.SetMuted(muted)
	}
	r.mu.Unlock()
	if !muted {
		r.requestKeyframe()
	}
}

func (r *relay) status(now time.Time) (bool, error) {
	if r.ctx.Err() != nil {
		return false, nil
	}
	if r.local.lost.Load() {
		return false, errors.New("media: relayed RTP track was removed")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done {
		if r.err == errUpstreamRead && now.Sub(r.doneAt) < unpublishGrace {
			return false, nil
		}
		if r.err != nil {
			return false, r.err
		}
		return false, errors.New("media: relayed track stopped unexpectedly")
	}
	return publicationReady(r.published.Load() && r.local.bound.Load() && !r.local.stopped.Load(), r.muted.Load(), r.forwarded.Load()), nil
}
