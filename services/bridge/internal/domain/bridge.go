// Package bridge описывает подключение одной конференции к двум LiveKit.
// Пересылка RTP, mute и запросы ключевых кадров. Управление слоями SVC не реализовано.
// Патчи server-sdk-go v2.20.1 из patches применяет bridge-go.sh. Pion без изменений.
package bridge

import (
	"context"
	"errors"
	"io"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"dipl/bridge/pkg/metrics"

	"github.com/go-logr/logr"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/interceptor"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/sdp/v3"
	"github.com/pion/webrtc/v4"
	"golang.org/x/sync/errgroup"
)

const (
	controlQueueSize = 128
	maxControlFrame  = 16 << 10
	maxBufferedBytes = 1 << 20

	dependencyDescriptorURI = "https://aomediacodec.github.io/av1-rtp-spec/#dependency-descriptor-rtp-header-extension"
)

var idPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// Session принадлежит одной горутине. Она вызывает Connect и Close по одному разу.
// Из других горутин сессию останавливают отменой родительского контекста.
type Session struct {
	ctx    context.Context
	cancel context.CancelCauseFunc

	writers sync.WaitGroup

	local   *Connection
	remote  *Connection
	routing RoutingTable
}

type Connection struct {
	ready chan struct{}
	room  *lksdk.Room
	dc    *webrtc.DataChannel
	send  chan []byte // Исходящие сообщения в этот LiveKit.
}

type Input struct {
	connection  *Connection
	participant *lksdk.RemoteParticipant // Непосредственный отправитель, включая соседний Bridge.
	publication *lksdk.RemoteTrackPublication
	track       *webrtc.TrackRemote
	author      string // Исходный пользователь, например alice.
}

type Output struct {
	connection *Connection
	track      *lksdk.LocalTrack

	mu          sync.Mutex
	publication *lksdk.LocalTrackPublication
}

type Route struct {
	ctx    context.Context
	cancel context.CancelFunc

	input  *Input
	output *Output

	// ID на входе → ID на выходе. После Store карту не изменяем.
	extensions atomic.Pointer[map[uint8]uint8]
}

type RoutingTable struct {
	workers sync.WaitGroup
	mu      sync.RWMutex
	routes  map[*lksdk.RemoteTrackPublication]*Route
}

// NewSession принимает контекст связи, а не отдельного gRPC-запроса Start.
func NewSession(parent context.Context) *Session {
	ctx, cancel := context.WithCancelCause(parent)
	return &Session{
		ctx: ctx, cancel: cancel,
		local:  &Connection{ready: make(chan struct{}), send: make(chan []byte, controlQueueSize)},
		remote: &Connection{ready: make(chan struct{}), send: make(chan []byte, controlQueueSize)},
		routing: RoutingTable{
			routes: make(map[*lksdk.RemoteTrackPublication]*Route),
		},
	}
}

// Done сигнализирует об остановке сессии, но не о завершении Close.
func (s *Session) Done() <-chan struct{} {
	return s.ctx.Done()
}

// Err возвращает причину остановки сессии или nil, пока она работает.
func (s *Session) Err() error {
	return context.Cause(s.ctx)
}

// Успех Connect означает готовность обоих транспортов.
// Начало RTP и синхронизация участников не входят в условие CONNECTED.
// traffic учитывает только remote; nil отключает учёт трафика.
func (s *Session) Connect(localURL, localToken, remoteURL, remoteToken string, traffic *metrics.Traffic) error {
	if err := s.Err(); err != nil {
		return err
	}

	// Таймаут из clean-upstream ограничивает только запуск.
	startup, cancel := context.WithTimeout(s.ctx, 20*time.Second)
	defer cancel()
	g, ctx := errgroup.WithContext(startup)
	g.Go(func() error {
		return s.local.Connect(ctx, localURL, localToken, s.remote, s, nil)
	})
	g.Go(func() error {
		return s.remote.Connect(ctx, remoteURL, remoteToken, s.local, s, traffic)
	})

	err := g.Wait()
	if err == nil {
		err = context.Cause(startup)
	}
	if err != nil {
		s.cancel(err)
		return s.Err()
	}

	// Обе стороны готовы. Только эти две горутины вызывают Send.
	for _, c := range []*Connection{s.local, s.remote} {
		dc := c.dc
		s.writers.Go(func() {
			for s.ctx.Err() == nil {
				select {
				case <-s.ctx.Done():
					return
				case data := <-c.send:
					// Очередь Go и внутренний буфер SCTP ограничены независимо.
					if dc.BufferedAmount() > maxBufferedBytes-uint64(len(data)) {
						s.cancel(errors.New("control send buffer full"))
						return
					}
					if err := dc.Send(data); err != nil {
						s.cancel(err)
						return
					}
				}
			}
		})
	}

	return nil
}

// Для пользователя доверяем только его identity. У соседнего Bridge
// исходный автор записан в имени трека.
func sourceIdentity(self string, sender *lksdk.RemoteParticipant, pub *lksdk.RemoteTrackPublication) (string, bool) {
	id := sender.Identity()
	if id == self || sender.Kind() != lksdk.ParticipantStandard || sender.Permissions().GetRecorder() {
		return "", false
	}
	if node, ok := strings.CutPrefix(id, "bridge:"); ok {
		if !idPattern.MatchString(node) {
			return "", false
		}
		id = pub.Name()
	}
	if id == "recorder" || !idPattern.MatchString(id) {
		return "", false
	}
	return id, true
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

// Add регистрирует ровно одну горутину на новый вход. Нулевой map означает остановку.
func (rt *RoutingTable) Add(r *Route) bool {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	pub := r.input.publication
	if rt.routes == nil || r.ctx.Err() != nil || pub.TrackRemote() != r.input.track {
		return false
	}
	if old := rt.routes[pub]; old != nil {
		if old.input.track == r.input.track {
			return false
		}
		old.Close()
	}
	rt.routes[pub] = r
	rt.workers.Add(1)
	return true
}

func (rt *RoutingTable) Get(pub *lksdk.RemoteTrackPublication) *Route {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	return rt.routes[pub]
}

func (rt *RoutingTable) Remove(r *Route) {
	rt.mu.Lock()
	pub := r.input.publication
	if rt.routes[pub] == r {
		delete(rt.routes, pub)
	}
	rt.mu.Unlock()
	rt.workers.Done()
}

func (r *Route) Close() {
	r.cancel()
}

func (r *Route) requestKeyframe() {
	in := r.input
	if in.track.Kind() != webrtc.RTPCodecTypeVideo || r.ctx.Err() != nil {
		return
	}
	in.participant.WritePLI(in.track.SSRC())
}

func (r *Route) SyncMute() {
	r.output.mu.Lock()
	defer r.output.mu.Unlock()
	if pub := r.output.publication; pub != nil {
		pub.SetMuted(r.input.publication.IsMuted())
	}
}

func (r *Route) Run() error {
	in, out := r.input, r.output
	if err := out.connection.WaitReady(r.ctx); err != nil {
		return err
	}

	// На вход отправляем PLI только для запросов к этому выходному треку.
	track, err := lksdk.NewLocalTrack(
		in.track.Codec().RTPCodecCapability,
		lksdk.WithRTCPHandler(func(pkt rtcp.Packet) {
			switch pkt.(type) {
			case *rtcp.PictureLossIndication, *rtcp.FullIntraRequest:
				if slices.Contains(pkt.DestinationSSRC(), uint32(out.track.SSRC())) {
					r.requestKeyframe()
				}
			}
		}),
	)
	if err != nil {
		return err
	}
	out.track = track

	// Выходные ID известны только после Bind. MID, RID и TWCC остаются
	// на своём транспорте. Нулевой ID означает отсутствие расширения на выходе.
	receiver := in.publication.Receiver()
	if receiver == nil || in.publication.TrackRemote() != in.track {
		return nil
	}
	track.OnBind(func() {
		out.mu.Lock()
		defer out.mu.Unlock()
		if r.ctx.Err() != nil || !track.IsBound() {
			return
		}
		incoming := receiver.GetParameters().HeaderExtensions
		outgoing := track.HeaderExtensions()
		ids := make(map[uint8]uint8, 2)
		for _, src := range incoming {
			if (src.URI != sdp.AudioLevelURI && src.URI != dependencyDescriptorURI) || src.ID < 1 || src.ID > 255 {
				continue
			}
			ids[uint8(src.ID)] = 0
			for _, dst := range outgoing {
				if dst.URI == src.URI && dst.ID > 0 && dst.ID <= 255 {
					ids[uint8(src.ID)] = uint8(dst.ID)
					break
				}
			}
		}
		r.extensions.Store(&ids)
	})
	track.OnUnbind(func() {
		out.mu.Lock()
		// SDK вызывает callback асинхронно. Трек мог снова пройти Bind.
		if !track.IsBound() {
			r.extensions.Store(nil)
		}
		out.mu.Unlock()
	})

	// Публикуем трек от имени исходного автора. SDK переносит только
	// метаданные медиа, а идентификаторы нового транспорта создаёт сам.
	info := in.publication.TrackInfo()
	if info == nil {
		return errors.New("missing source track info")
	}
	stream := strings.TrimPrefix(info.Stream, in.author+"/")
	if stream == "" {
		switch info.Source {
		case livekit.TrackSource_SCREEN_SHARE, livekit.TrackSource_SCREEN_SHARE_AUDIO:
			stream = "screen"
		default:
			stream = "camera"
		}
	}
	publisher := out.connection.room.LocalParticipant
	pub, err := publisher.PublishTrack(track, &lksdk.TrackPublicationOptions{
		Name: in.author, Source: info.Source, Stream: in.author + "/" + stream,
	}, lksdk.WithRelayTrackInfo(info))
	if err != nil {
		return err
	}
	// PublishTrack может завершиться уже после отмены. Удаляем только свой SID.
	defer publisher.UnpublishTrack(pub.SID())
	if err := r.ctx.Err(); err != nil {
		return err
	}

	// Пока ждали PublishTrack, вход мог сменить состояние несколько раз.
	out.mu.Lock()
	out.publication = pub
	out.mu.Unlock()
	r.SyncMute()

	// Прерываем заблокированный Read при отмене маршрута или всей сессии.
	stop := context.AfterFunc(r.ctx, func() {
		_ = in.track.SetReadDeadline(time.Now())
	})
	defer stop()

	// Буфер и пакет переиспользуем до конца маршрута.
	var buf [1500]byte // Стандартный ReceiveMTU Pion.
	var packet rtp.Packet
	// Отдельный буфер позволяет менять ID местами, не затирая входные данные.
	var rewritten [2]rtp.Extension
	for {
		select {
		case <-r.ctx.Done():
			return r.ctx.Err()
		default:
		}

		n, _, err := in.track.Read(buf[:])
		if err != nil {
			return err
		}
		if err := r.ctx.Err(); err != nil {
			return err
		}
		if err := packet.Unmarshal(buf[:n]); err != nil {
			return err
		}

		ids := r.extensions.Load()
		if ids == nil || !track.IsBound() {
			continue
		}

		// Расширения переносим по ID. SSRC и payload type заменит Pion.
		header := packet.Header
		packet.Extensions = rewritten[:0]
		packet.Extension = false
		packet.ExtensionProfile = 0
		for from, to := range *ids {
			data := header.GetExtension(from)
			if data == nil {
				continue
			}
			if to == 0 {
				return errors.New("required RTP extension not negotiated on output")
			}
			packet.Extension = true
			if packet.ExtensionProfile == 0 {
				packet.ExtensionProfile = rtp.ExtensionProfileOneByte
			}
			if to > 14 || len(data) == 0 || len(data) > 16 {
				packet.ExtensionProfile = rtp.ExtensionProfileTwoByte
			}
			if err := packet.SetExtension(to, data); err != nil {
				return err
			}
		}

		if err := track.WriteRTP(&packet, nil); err != nil {
			return err
		}
		// Возвращаем входной срез расширений для следующего Unmarshal.
		packet.Extensions = header.Extensions
	}
}

// Close вызывает владелец после возврата Connect, в том числе при ошибке.
func (s *Session) Close() {
	s.cancel(context.Canceled)

	// Отмена выше разбудит WaitReady и прервёт чтение RTP. Больше не
	// принимаем маршруты и оставляем Room живыми до конца UnpublishTrack.
	s.routing.mu.Lock()
	s.routing.routes = nil
	s.routing.mu.Unlock()
	s.routing.workers.Wait()

	for _, c := range []*Connection{s.local, s.remote} {
		if c.dc != nil {
			_ = c.dc.Close()
		}
		if c.room != nil {
			c.room.Disconnect()
			<-c.room.Done()
		}
	}

	// Каналы send не закрываем: запоздалый OnMessage не должен вызвать panic.
	s.writers.Wait()
}