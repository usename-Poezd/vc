package main

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

func sourceIdentity(self, participant, trackName string) (string, bool) {
	if participant == self {
		return "", false
	}
	author := participant
	if node, ok := strings.CutPrefix(participant, "bridge:"); ok {
		if !idPattern.MatchString(node) {
			return "", false
		}
		author = trackName
	}
	if author == "recorder" || !idPattern.MatchString(author) {
		return "", false
	}
	return author, true
}

// Only the reconciliation loop changes subscription ownership. Workers report
// against a particular relay object, never against a potentially reused SID.
type subscription struct {
	pub   *lksdk.RemoteTrackPublication
	relay *relay
	seen  bool
}

type direction struct {
	source      *lksdk.Room
	destination *lksdk.LocalParticipant
	feedback    *feedbackRouter
	tracks      map[string]*subscription
	pending     chan struct{}
}

func newDirection(source, destination *lksdk.Room, feedback *feedbackRouter) *direction {
	return &direction{source: source, destination: destination.LocalParticipant, feedback: feedback,
		tracks: make(map[string]*subscription), pending: make(chan struct{}, 10)}
}

func (s *session) media(local, remote *feedbackRouter, connected func()) {
	directions := [2]*direction{newDirection(s.rooms[0], s.rooms[1], remote), newDirection(s.rooms[1], s.rooms[0], local)}
	defer func() {
		for _, d := range directions {
			for _, sub := range d.tracks {
				if sub.relay != nil {
					sub.relay.stop()
				}
			}
		}
	}()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for s.ctx.Err() == nil {
		ready := true
		for _, d := range directions {
			ok, err := d.reconcile(s)
			if err != nil {
				s.fail(err)
				return
			}
			ready = ready && ok
		}
		if ready && connected != nil && s.ctx.Err() == nil {
			connected()
			connected = nil
		}
		select {
		case <-s.ctx.Done():
			return
		case <-s.changed:
		case <-ticker.C:
		}
	}
}

// A SID can outlive its publication or its receiver. Retire the old reader
// before looking at its status: EOF/loss from a replaced track is not fatal.
func (d *direction) current(sid string, pub *lksdk.RemoteTrackPublication, remote *webrtc.TrackRemote) *subscription {
	sub := d.tracks[sid]
	if sub == nil {
		return nil
	}
	if sub.relay != nil && (sub.pub != pub || sub.relay.remote != remote) {
		sub.relay.stop()
		sub.relay = nil
	}
	if sub.pub != pub {
		delete(d.tracks, sid)
		return nil
	}
	return sub
}

func (d *direction) reconcile(s *session) (bool, error) {
	ready := true
	self := d.source.LocalParticipant.Identity()
	for _, p := range d.source.GetRemoteParticipants() {
		standard := p.Kind() == lksdk.ParticipantStandard && !p.Permissions().GetRecorder()
		for _, publication := range p.TrackPublications() {
			if s.ctx.Err() != nil {
				return false, nil
			}
			pub := publication.(*lksdk.RemoteTrackPublication)
			sid := pub.SID()
			var author string
			var allowed bool
			if standard {
				author, allowed = sourceIdentity(self, p.Identity(), pub.Name())
			}
			if !allowed {
				if sub := d.tracks[sid]; sub != nil && sub.pub == pub {
					if err := pub.SetSubscribed(false); err != nil {
						return false, linkFailure("unsubscribe failed")
					}
				}
				continue
			}
			remote := pub.TrackRemote()
			sub := d.current(sid, pub, remote)
			if sub == nil {
				sub = &subscription{pub: pub}
				d.tracks[sid] = sub
				if err := pub.SetSubscribed(true); err != nil {
					s.failedSubscriptions.Store(pub, true)
					s.wake()
					ready = false
					sub.seen = true
					continue
				}
				if pub.Kind() == lksdk.TrackKindVideo {
					if err := pub.SetVideoQuality(livekit.VideoQuality_HIGH); err != nil {
						return false, linkFailure("video subscription failed")
					}
				}
			}
			sub.seen = true
			if _, failed := s.failedSubscriptions.LoadAndDelete(pub); failed {
				return false, linkFailure("subscription failed")
			}
			if remote == nil {
				ready = ready && pub.IsMuted()
				continue
			}
			if sub.relay == nil {
				release := d.reservePublication()
				if release == nil {
					ready = false
					continue
				}
				r, err := d.start(s, p, pub, remote, author, release)
				if err != nil {
					release()
					return false, err
				}
				sub.relay = r
			}
			r := sub.relay
			r.setMuted(pub.IsMuted())
			ok, err := r.status()
			if err != nil {
				return false, err
			}
			ready = ready && ok
		}
	}
	for sid, sub := range d.tracks {
		if !sub.seen {
			if sub.relay != nil {
				sub.relay.stop()
			}
			s.failedSubscriptions.Delete(sub.pub)
			delete(d.tracks, sid)
		}
		sub.seen = false
	}
	return ready, nil
}

// A retired PublishTrack may still be pending in the SDK. It keeps its slot
// until it returns, including when a replacement has the same source SID.
func (d *direction) reservePublication() func() {
	select {
	case d.pending <- struct{}{}:
		return sync.OnceFunc(func() { <-d.pending })
	default:
		return nil
	}
}

type relay struct {
	ctx              context.Context
	cancel           context.CancelFunc
	remote           *webrtc.TrackRemote
	local            *localTrack
	requestKeyframe  func()
	release          func()
	done             chan struct{}
	publication      atomic.Pointer[lksdk.LocalTrackPublication]
	muted, forwarded atomic.Bool
	failure          atomic.Pointer[relayFailure]
}

type relayFailure struct {
	err      error
	deadline time.Time
}

func (d *direction) start(s *session, p *lksdk.RemoteParticipant, pub *lksdk.RemoteTrackPublication, remote *webrtc.TrackRemote, author string, release func()) (*relay, error) {
	info, receiver := pub.TrackInfo(), pub.Receiver()
	if info == nil || receiver == nil {
		return nil, linkFailure("missing track metadata")
	}
	ctx, cancel := context.WithCancel(s.ctx)
	r := &relay{ctx: ctx, cancel: cancel, remote: remote, release: release, done: make(chan struct{})}
	r.muted.Store(info.Muted)
	r.requestKeyframe = func() {
		if remote.Kind() == webrtc.RTPCodecTypeVideo && ctx.Err() == nil {
			p.WritePLI(remote.SSRC())
		}
	}
	opts := publicationOptions(author, info)
	local, err := newLocalTrack(remote.Codec().RTPCodecCapability, uuid.NewString(), author, info, receiver.GetParameters().HeaderExtensions, d.feedback, r.requestKeyframe, s.wake)
	if err != nil {
		cancel()
		return nil, err
	}
	r.local = local
	s.workers.Go(func() {
		defer close(r.done)
		defer s.wake()
		defer release()
		if ctx.Err() != nil {
			return
		}
		out, err := d.destination.PublishTrack(local, opts)
		if err != nil {
			r.failure.Store(&relayFailure{err: linkFailure("publication failed")})
			return
		}
		r.publication.Store(out)
		if ctx.Err() == nil {
			s.wake()
			if failure := r.forward(s.wake); failure != nil {
				r.failure.Store(failure)
				s.wake()
				<-ctx.Done()
			}
		}
		// Disconnect tears down all tracks on session shutdown. On replacement
		// only this worker knows the SID of its (possibly late) publication.
		if s.ctx.Err() == nil {
			if err := d.destination.UnpublishTrack(out.SID()); err != nil {
				s.fail(linkFailure("unpublish failed"))
			}
		}
	})
	return r, nil
}

func (r *relay) forward(wake func()) *relayFailure {
	var packet rtp.Packet
	var buf [2048]byte
	for r.ctx.Err() == nil {
		n, _, err := r.remote.Read(buf[:])
		if err != nil {
			return &relayFailure{err: linkFailure("source RTP stopped"), deadline: time.Now().Add(2 * time.Second)}
		}
		if r.muted.Load() {
			continue
		}
		if err = packet.Unmarshal(buf[:n]); err != nil {
			return &relayFailure{err: linkFailure("malformed RTP")}
		}
		written, err := r.local.write(&packet)
		if err != nil {
			return &relayFailure{err: err}
		}
		if written && !r.forwarded.Load() {
			r.forwarded.Store(true)
			wake()
		}
	}
	return nil
}

func (r *relay) setMuted(muted bool) {
	if r.muted.Load() != muted {
		if !muted {
			r.forwarded.Store(false)
		}
		r.muted.Store(muted)
		if !muted {
			r.requestKeyframe()
		}
	}
	if pub := r.publication.Load(); pub != nil && pub.IsMuted() != muted {
		pub.SetMuted(muted)
	}
}

func (r *relay) status() (bool, error) {
	if r.local.lost.Load() {
		return false, linkFailure("output track lost")
	}
	if f := r.failure.Load(); f != nil {
		if time.Now().Before(f.deadline) {
			return false, nil
		}
		return false, f.err
	}
	if r.publication.Load() == nil || !r.local.bound.Load() {
		return false, nil
	}
	r.release()
	return r.muted.Load() || r.forwarded.Load(), nil
}

func (r *relay) stop() {
	r.local.stop()
	r.cancel()
	if r.publication.Load() != nil {
		_ = r.remote.SetReadDeadline(time.Now())
		<-r.done
		_ = r.remote.SetReadDeadline(time.Time{})
	}
}
