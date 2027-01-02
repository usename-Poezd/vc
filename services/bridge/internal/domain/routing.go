package bridge

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/sdp/v3"
	"github.com/pion/webrtc/v4"
)

const dependencyDescriptorURI = "https://aomediacodec.github.io/av1-rtp-spec/#dependency-descriptor-rtp-header-extension"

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
