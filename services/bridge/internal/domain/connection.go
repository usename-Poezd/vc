package bridge

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"dipl/bridge/pkg/metrics"

	"github.com/go-logr/logr"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/interceptor"
	"github.com/pion/webrtc/v4"
)

const (
	controlQueueSize = 128
	maxControlFrame  = 16 << 10
	maxBufferedBytes = 1 << 20
)

type Connection struct {
	ready chan struct{}
	room  *lksdk.Room
	dc    *webrtc.DataChannel
	send  chan []byte // Исходящие сообщения в этот LiveKit.
}

// Connect устанавливает одну сторону. ctx действует только во время запуска.
// Долгоживущие маршруты получают родительский контекст сессии.
func (c *Connection) Connect(
	ctx context.Context, url, token string,
	dst *Connection, s *Session, traffic *metrics.Traffic,
) error {
	fail := s.cancel
	// 1. Регистрируем обработчики до входа в комнату.
	cb := lksdk.NewRoomCallback()
	var self *lksdk.LocalParticipant // Инициализируется до Join.
	// SDK сообщает и о треках из JoinResponse, и о новых публикациях.
	cb.OnTrackPublished = func(pub *lksdk.RemoteTrackPublication, sender *lksdk.RemoteParticipant) {
		if _, ok := sourceIdentity(self.Identity(), sender, pub); !ok {
			return
		}
		if err := pub.SetSubscribed(true); err != nil {
			fail(err)
			return
		}
		if pub.Kind() == lksdk.TrackKindVideo {
			if err := pub.SetVideoQuality(livekit.VideoQuality_HIGH); err != nil {
				fail(err)
			}
		}
	}

	// Только теперь доступен TrackRemote. Повторно проверяем автора
	// по текущей публикации и не сохраняем промежуточную таблицу подписок.
	cb.OnTrackSubscribed = func(track *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, sender *lksdk.RemoteParticipant) {
		author, ok := sourceIdentity(self.Identity(), sender, pub)
		if !ok {
			if err := pub.SetSubscribed(false); err != nil {
				fail(err)
			}
			return
		}
		// Обе стороны известны сразу. Здесь нельзя ждать готовности dst.
		routeCtx, cancel := context.WithCancel(s.ctx)
		route := &Route{
			ctx: routeCtx, cancel: cancel,
			input: &Input{
				connection: c, participant: sender,
				publication: pub, track: track, author: author,
			},
			output: &Output{connection: dst},
		}
		if !s.routing.Add(route) {
			cancel()
			return
		}

		go func() {
			defer s.routing.Remove(route)
			defer route.Close()
			if err := route.Run(); err != nil && route.ctx.Err() == nil && !errors.Is(err, io.EOF) {
				fail(err)
			}
		}()
	}
	cb.OnTrackUnsubscribed = func(track *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, _ *lksdk.RemoteParticipant) {
		if route := s.routing.Get(pub); route != nil && route.input.track == track {
			route.Close()
		}
	}

	cb.OnTrackMuted = func(pub lksdk.TrackPublication, _ lksdk.Participant) {
		remote, ok := pub.(*lksdk.RemoteTrackPublication)
		if !ok {
			return
		}
		if route := s.routing.Get(remote); route != nil {
			route.SyncMute()
		}
	}
	cb.OnTrackUnmuted = cb.OnTrackMuted

	cb.OnDisconnected = func() { fail(errors.New("room disconnected")) }
	cb.OnReconnecting = func() { fail(errors.New("room reconnecting")) }
	cb.OnSignalReconnecting = cb.OnReconnecting
	cb.OnRoomMoved = func(string, string) { fail(errors.New("room moved")) }
	c.room = lksdk.NewRoom(cb)
	// При отказе Join SDK может записать HTTP-заголовок с JWT в лог.
	c.room.SetLogger(logger.LogRLogger(logr.Discard()))
	self = c.room.LocalParticipant

	// Обеим PC нужен одинаковый контроль состояния.
	watch := func(pc *webrtc.PeerConnection) chan struct{} {
		ready := make(chan struct{})
		connected := sync.OnceFunc(func() { close(ready) })
		onState := func(state webrtc.PeerConnectionState) {
			switch state {
			case webrtc.PeerConnectionStateConnected:
				connected()
			case webrtc.PeerConnectionStateFailed, webrtc.PeerConnectionStateClosed,
				webrtc.PeerConnectionStateDisconnected:
				fail(errors.New("peer connection lost"))
			}
		}
		pc.OnConnectionStateChange(onState)
		onState(pc.ConnectionState())
		return ready
	}

	// 2. Устанавливаем OnMessage до запуска чтения SCTP. Первый список
	// участников может прийти сразу после открытия канала.
	opened := make(chan struct{})
	var publisherReady chan struct{}
	self.SetPublisherInitializer(func(pc *webrtc.PeerConnection) error {
		publisherReady = watch(pc)
		dc, err := pc.CreateDataChannel("vks.roomcontrol.v3", nil)
		if err != nil {
			return err
		}
		c.dc = dc
		dc.OnMessage(func(msg webrtc.DataChannelMessage) {
			if msg.IsString || len(msg.Data) == 0 || len(msg.Data) > maxControlFrame {
				fail(errors.New("invalid control frame"))
				return
			}
			// Pion выделяет отдельный срез для каждого сообщения.
			select {
			case dst.send <- msg.Data:
			default:
				fail(errors.New("control queue overflow"))
			}
		})
		dc.OnOpen(func() { close(opened) })
		dc.OnClose(func() { fail(errors.New("control channel closed")) })
		dc.OnError(func(err error) { fail(err) })
		return nil
	})

	// 3. Входим в комнату без автоматической подписки на треки.
	var interceptors []interceptor.Factory
	if traffic != nil {
		interceptors = []interceptor.Factory{traffic}
	}
	err := c.room.JoinWithContextAndToken(ctx, url, token,
		lksdk.WithConnectTimeout(15*time.Second),
		lksdk.WithAutoSubscribe(false),
		lksdk.WithDisableRegionDiscovery(),
		lksdk.WithInterceptors(interceptors),
		lksdk.WithIncludeDefaultInterceptors(true),
	)
	if err != nil {
		return err
	}

	// 4. Поднимаем Publisher даже в пустой комнате.
	pub, sub := self.GetPublisherPeerConnection(), self.GetSubscriberPeerConnection()
	if pub == nil || sub == nil || publisherReady == nil {
		return errors.New("missing peer connection")
	}
	subscriberReady := watch(sub)
	if err := self.EnsurePublisherConnected(ctx); err != nil {
		return err
	}

	// 5. Ждём только обе PC и наш DC. В комнате может не быть треков.
	for _, ready := range []chan struct{}{publisherReady, subscriberReady, opened} {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-ready:
		}
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	close(c.ready)
	return nil
}

func (c *Connection) WaitReady(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.ready:
		return ctx.Err()
	}
}
