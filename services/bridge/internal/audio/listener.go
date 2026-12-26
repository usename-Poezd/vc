package audio

import (
	"context"
	"encoding/json"
	"strconv"
	"time"

	"github.com/livekit/protocol/livekit"
	lk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
)

type listener struct {
	cancel context.CancelFunc
	until  time.Time // меняет только цикл Run
	renew  chan lease
}

func (l *listener) run(ctx context.Context, url, user string, fan *fanout) {
	for {
		select {
		case <-ctx.Done():
			return
		case grant := <-l.renew:
			if time.Now().Before(grant.expires) {
				l.publish(ctx, url, user, fan, grant)
			}
		}
	}
}

// Получатель и отправитель состоят в отдельной комнате. Никаких публикаций
// слотов в основной комнате: их не увидят ни другие клиенты, ни Recorder.
func (l *listener) publish(parent context.Context, url, user string, fan *fanout, grant lease) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	cb := lk.NewRoomCallback()
	cb.OnDisconnected = cancel
	cb.OnReconnecting = cancel
	joined := make(chan struct{}, 1)
	cb.OnParticipantConnected = func(*lk.RemoteParticipant) {
		select {
		case joined <- struct{}{}:
		default:
		}
	}
	room := lk.NewRoom(cb)
	defer room.Disconnect()
	if room.JoinWithToken(url, grant.token, lk.WithAutoSubscribe(false), lk.WithDisableRegionDiscovery()) != nil {
		return
	}
	var tracks [slotCount]*webrtc.TrackLocalStaticRTP
	var clocks [slotCount]timeline
	codec := webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2, SDPFmtpLine: "minptime=10;useinbandfec=1"}
	for i := range tracks {
		if ctx.Err() != nil {
			return
		}
		name := "slot:" + strconv.Itoa(i)
		track, err := webrtc.NewTrackLocalStaticRTP(codec, name, name)
		if err != nil {
			return
		}
		_, err = room.LocalParticipant.PublishTrack(track, &lk.TrackPublicationOptions{Name: name, Stream: name, Source: livekit.TrackSource_MICROPHONE})
		if err != nil {
			return
		}
		tracks[i] = track
	}
	out := &output{queue: make(chan delivery, 32)}
	fan.mu.Lock()
	fan.listeners[user] = out
	fan.mu.Unlock()
	defer fan.detach(user, out)
	var last layout
	heartbeat := time.NewTimer(0)
	defer heartbeat.Stop()
	sendMap := func() error {
		data, _ := json.Marshal(struct {
			Sources layout `json:"sources"`
		}{last})
		heartbeat.Reset(2 * time.Second)
		return room.LocalParticipant.PublishData(data, lk.WithDataPublishTopic("audio.slots"), lk.WithDataPublishReliable(true))
	}
	deliver := func(d delivery) bool {
		// Включает пропуски, ошибки и отмену. После синхронного WriteRTP
		// полезная нагрузка больше не нужна этому слушателю.
		defer d.packet.release()
		now := time.Now()
		if !now.Before(grant.expires) || ctx.Err() != nil {
			return false
		}
		if now.Sub(d.at) > 150*time.Millisecond {
			return true
		}
		if d.slots != last {
			last = d.slots
			if sendMap() != nil {
				return false
			}
		}
		if d.packet == nil {
			return true
		}
		p, ok := clocks[d.index].rewrite(d.slots[d.index], &d.packet.Packet, d.at)
		return !ok || tracks[d.index].WriteRTP(&p) == nil
	}
	for {
		select {
		case <-ctx.Done():
			return
		case grant = <-l.renew:
		case <-joined:
			heartbeat.Reset(0)
		case <-heartbeat.C:
			if ctx.Err() != nil || !time.Now().Before(grant.expires) || sendMap() != nil {
				return
			}
		case d := <-out.queue:
			if !deliver(d) {
				return
			}
		}
	}
}
