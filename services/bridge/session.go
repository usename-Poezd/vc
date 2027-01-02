package main

import (
	"context"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"github.com/livekit/protocol/logger"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/interceptor"
	"github.com/pion/webrtc/v4"
)

func init() {
	// SDK signaling errors may include credentials and full connection URLs.
	lksdk.SetLogger(logger.LogRLogger(logr.Discard()))
}

// A control owns the queue going OUT of its Room. The opposite publisher
// can fill it before this publisher (or even its PeerConnection) exists.
type control struct {
	dc    *webrtc.DataChannel
	open  chan struct{}
	queue chan []byte
}

func newControl() *control {
	return &control{open: make(chan struct{}), queue: make(chan []byte, 128)}
}

func (c *control) enqueue(msg webrtc.DataChannelMessage) error {
	if msg.IsString || len(msg.Data) == 0 || len(msg.Data) > 16384 {
		return linkFailure("invalid control frame")
	}
	select {
	case c.queue <- msg.Data:
		return nil
	default:
		return linkFailure("control queue overflow")
	}
}

func (c *control) attach(pc *webrtc.PeerConnection, target *control, fail func(error)) error {
	// DCEP defaults are ordered, reliable and not negotiated out of band.
	dc, err := pc.CreateDataChannel("vks.roomcontrol.v3", nil)
	if err != nil {
		return err
	}
	c.dc = dc
	dc.OnMessage(func(msg webrtc.DataChannelMessage) {
		if err := target.enqueue(msg); err != nil {
			fail(err)
		}
	})
	dc.OnClose(func() { fail(linkFailure("control channel closed")) })
	dc.OnError(func(error) { fail(linkFailure("control channel error")) })
	opened := sync.OnceFunc(func() { close(c.open) })
	dc.OnOpen(opened)
	if dc.ReadyState() == webrtc.DataChannelStateOpen {
		opened()
	}
	return nil
}

func canSend(buffered uint64, size int) bool {
	return buffered <= 1<<20 && uint64(size) <= 1<<20-buffered
}

func (c *control) write(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return nil
	case <-c.open:
	}
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return nil
		case frame := <-c.queue:
			if !canSend(c.dc.BufferedAmount(), len(frame)) {
				return linkFailure("control send buffer full")
			}
			if err := c.dc.Send(frame); err != nil {
				return linkFailure("control send failed")
			}
		}
	}
	return nil
}

type session struct {
	ctx                 context.Context
	spec                linkSpec
	fail                func(error)
	rooms               [2]*lksdk.Room
	control             [2]*control
	changed             chan struct{}
	failedSubscriptions sync.Map // *RemoteTrackPublication, not just a reusable SID
	release             chan struct{}
	workers             sync.WaitGroup
}

func (s *session) wake() {
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

func newSession(ctx context.Context, spec linkSpec, fail func(error)) *session {
	s := &session{ctx: ctx, spec: spec, changed: make(chan struct{}, 1), release: make(chan struct{}), control: [2]*control{newControl(), newControl()}}
	var once sync.Once
	s.fail = func(err error) {
		if ctx.Err() == nil {
			once.Do(func() { fail(err) })
		}
	}
	for i := range s.rooms {
		r := lksdk.NewRoom(s.callbacks())
		r.LocalParticipant.SetPublisherInitializer(func(pc *webrtc.PeerConnection) error {
			return s.control[i].attach(pc, s.control[1-i], s.fail)
		})
		s.rooms[i] = r
	}
	return s
}

func (s *session) callbacks() *lksdk.RoomCallback {
	cb := lksdk.NewRoomCallback()
	cb.OnDisconnected = func() { s.fail(linkFailure("room disconnected")) }
	cb.OnReconnecting = func() { s.fail(linkFailure("room reconnecting")) }
	cb.OnSignalReconnecting = cb.OnReconnecting
	cb.OnRoomMoved = func(string, string) { s.fail(linkFailure("room moved")) }
	cb.OnParticipantConnected = func(*lksdk.RemoteParticipant) { s.wake() }
	cb.OnParticipantDisconnected = cb.OnParticipantConnected
	cb.OnTrackPublished = func(*lksdk.RemoteTrackPublication, *lksdk.RemoteParticipant) { s.wake() }
	cb.OnTrackUnpublished = cb.OnTrackPublished
	cb.OnTrackSubscribed = func(*webrtc.TrackRemote, *lksdk.RemoteTrackPublication, *lksdk.RemoteParticipant) { s.wake() }
	cb.OnTrackUnsubscribed = cb.OnTrackSubscribed
	cb.OnTrackMuted = func(lksdk.TrackPublication, lksdk.Participant) { s.wake() }
	cb.OnTrackUnmuted = cb.OnTrackMuted
	cb.OnLocalTrackUnpublished = func(*lksdk.LocalTrackPublication, *lksdk.LocalParticipant) { s.wake() }
	cb.OnTrackSubscriptionFailed = func(sid string, p *lksdk.RemoteParticipant) {
		for _, pub := range p.TrackPublications() {
			if pub.SID() == sid {
				s.failedSubscriptions.Store(pub, true)
				s.wake()
				break
			}
		}
	}
	return cb
}

func (s *session) connect(local, remote []interceptor.Factory) bool {
	joined := make(chan struct{}, 2)
	for i, c := range s.control {
		s.workers.Go(func() {
			if err := c.write(s.ctx); err != nil {
				s.fail(err)
			}
		})
		s.workers.Go(func() {
			url, token, factories := s.spec.localURL, s.spec.localToken, local
			if i == 1 {
				url, token, factories = s.spec.remoteURL, s.spec.remoteToken, remote
			}
			r := s.rooms[i]
			if err := s.join(r, c, url, token, factories); err != nil {
				s.fail(err)
			} else if s.ctx.Err() == nil {
				joined <- struct{}{}
				<-s.release
			}
			if c.dc != nil {
				_ = c.dc.Close()
			}
			r.Disconnect()
			<-r.Done()
		})
	}
	for range s.rooms {
		select {
		case <-s.ctx.Done():
			return false
		case <-joined:
		}
	}
	return s.ctx.Err() == nil
}

func (s *session) join(r *lksdk.Room, c *control, url, token string, factories []interceptor.Factory) error {
	if err := r.JoinWithContextAndToken(s.ctx, url, token, lksdk.WithAutoSubscribe(false), lksdk.WithDisableRegionDiscovery(),
		lksdk.WithConnectTimeout(15*time.Second),
		lksdk.WithInterceptors(factories), lksdk.WithIncludeDefaultInterceptors(true)); err != nil {
		return err
	}
	if err := s.ctx.Err(); err != nil {
		return err
	}
	p := r.LocalParticipant
	if r.Name() != s.spec.meeting || p.Identity() != "bridge:"+s.spec.node || r.ConnectionState() != lksdk.ConnectionStateConnected {
		return linkFailure("unexpected room or participant")
	}
	var ready [2]chan struct{}
	for i, pc := range []*webrtc.PeerConnection{p.GetPublisherPeerConnection(), p.GetSubscriberPeerConnection()} {
		if pc == nil {
			return linkFailure("missing peer connection")
		}
		ready[i] = make(chan struct{})
		connected := sync.OnceFunc(func() { close(ready[i]) })
		watch := func(state webrtc.PeerConnectionState) {
			switch state {
			case webrtc.PeerConnectionStateConnected:
				connected()
			case webrtc.PeerConnectionStateFailed, webrtc.PeerConnectionStateClosed, webrtc.PeerConnectionStateDisconnected:
				s.fail(linkFailure("peer connection lost"))
			}
		}
		pc.OnConnectionStateChange(watch)
		watch(pc.ConnectionState())
	}
	if err := p.EnsurePublisherConnected(s.ctx); err != nil {
		return err
	}
	for _, ch := range []chan struct{}{ready[0], ready[1], c.open} {
		select {
		case <-s.ctx.Done():
			return s.ctx.Err()
		case <-ch:
		}
	}
	return nil
}

func (s *session) close() {
	close(s.release)
	s.workers.Wait()
}
