package audio

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/livekit/protocol/livekit"
	lk "github.com/livekit/server-sdk-go/v2"
	"github.com/nats-io/nats.go"
	"github.com/pion/webrtc/v4"
)

// На встречу и SFU — один вход. На получателя — одна очередь независимо от
// количества микрофонов. Медленный получатель не блокирует остальных.
type fanout struct {
	mu        sync.Mutex
	listeners map[string]*output
}

func newFanout() *fanout { return &fanout{listeners: make(map[string]*output)} }

type output struct {
	slots      layout
	queue      chan delivery
	nextUpdate time.Time
}
type delivery struct {
	slots  layout
	index  int
	packet *sharedPacket
	at     time.Time
}

// dispatch заимствует ссылку селектора. До отправки выдаём каждой очереди
// свою ссылку: получатель может завершить WriteRTP ещё до конца обхода.
func (f *fanout) dispatch(top []string, user string, p *sharedPacket, now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for self, out := range f.listeners {
		if p == nil {
			if !out.slots.assign(top, self) && now.Before(out.nextUpdate) {
				continue
			}
			// Повторяем карту даже после переполнения очереди и при полном молчании.
			select {
			case out.queue <- delivery{slots: out.slots, at: now}:
				out.nextUpdate = now.Add(time.Second)
			default:
				out.nextUpdate = time.Time{}
			}
			continue
		}
		for i, name := range out.slots {
			if name == user {
				p.refs.Add(1)
				select {
				case out.queue <- delivery{out.slots, i, p, now}:
				default:
					p.release()
				}
				break
			}
		}
	}
}

func (f *fanout) detach(user string, out *output) {
	f.mu.Lock()
	if f.listeners[user] == out {
		delete(f.listeners, user)
	}
	f.mu.Unlock()
	// dispatch держит mu до последней отправки. Новых отправителей уже нет,
	// даже если этот выход заменило повторное подключение.
	close(out.queue)
	for d := range out.queue {
		d.packet.release()
	}
}

type input struct {
	user     string
	local    *lk.RemoteParticipant
	bridge   string
	reported float32
	measured time.Time
	level    uint8
	track    *webrtc.TrackRemote
	pub      *lk.RemoteTrackPublication
}
type incomingPacket struct {
	src    *input
	packet *sharedPacket
}

func original(identity, name string) string {
	if strings.HasPrefix(identity, "bridge:") && id.MatchString(strings.TrimPrefix(identity, "bridge:")) {
		identity = name
	}
	if !id.MatchString(identity) {
		return ""
	}
	return identity
}
func (f *fanout) run(ctx context.Context, url string, renew <-chan lease, levels levelBus) {
	for {
		select {
		case <-ctx.Done():
			return
		case grant := <-renew:
			if time.Now().Before(grant.expires) {
				f.receive(ctx, url, grant.token, levels)
				f.dispatch(nil, "", nil, time.Now())
			}
		}
	}
}

// Отказ подписки или смена транспорта требуют свежего разрешения. После
// Disconnect очередная команда пересоберёт подписки без старых SSRC.
func (f *fanout) receive(parent context.Context, url, token string, levels levelBus) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	cb := lk.NewRoomCallback()
	cb.OnDisconnected = cancel
	cb.OnReconnecting = cancel
	changed := make(chan struct{}, 1)
	wake := func() {
		select {
		case changed <- struct{}{}:
		default:
		}
	}
	cb.OnTrackPublished = func(*lk.RemoteTrackPublication, *lk.RemoteParticipant) { wake() }
	cb.OnTrackUnpublished = cb.OnTrackPublished
	cb.OnTrackMuted = func(lk.TrackPublication, lk.Participant) { wake() }
	cb.OnTrackUnmuted = cb.OnTrackMuted
	cb.OnTrackSubscribed = func(*webrtc.TrackRemote, *lk.RemoteTrackPublication, *lk.RemoteParticipant) { wake() }
	cb.OnTrackUnsubscribed = cb.OnTrackSubscribed
	cb.OnTrackSubscriptionFailed = func(string, *lk.RemoteParticipant) { cancel() }
	room := lk.NewRoom(cb)
	var wg sync.WaitGroup
	packets := make(chan incomingPacket, 256)
	defer func() {
		cancel()
		room.Disconnect()
		wg.Wait()
		close(packets)
		for in := range packets {
			in.packet.release()
		}
	}()
	if room.JoinWithToken(url, token, lk.WithAutoSubscribe(false), lk.WithDisableRegionDiscovery()) != nil {
		return
	}
	reports := make(chan *nats.Msg, 32)
	sub, err := levels.nc.ChanSubscribe(levels.subject("*"), reports)
	if err != nil {
		return
	}
	defer sub.Unsubscribe()
	share := time.NewTicker(100 * time.Millisecond)
	defer share.Stop()
	var sel selector
	inputs := make(map[string]*input)
	requested := make(map[*lk.RemoteTrackPublication]bool)
	reconcile := func() bool {
		seen := make(map[*lk.RemoteTrackPublication]bool)
		for _, person := range room.GetRemoteParticipants() {
			for _, publication := range person.TrackPublications() {
				pub, ok := publication.(*lk.RemoteTrackPublication)
				if !ok || pub.Source() != livekit.TrackSource_MICROPHONE {
					continue
				}
				user := original(person.Identity(), pub.Name())
				if user == "" {
					continue
				}
				seen[pub] = true
				if !requested[pub] {
					if pub.SetSubscribed(true) != nil {
						return false
					}
					requested[pub] = true
				}
				tr := pub.TrackRemote()
				receiver := pub.Receiver()
				if tr == nil || receiver == nil || pub.IsMuted() {
					continue
				}
				if prior := inputs[user]; prior != nil {
					if prior.track == tr || prior.pub != pub {
						continue
					}
					sel.remove(user)
				}
				src := &input{user: user, track: tr, pub: pub}
				if edge, ok := strings.CutPrefix(person.Identity(), "bridge:"); ok {
					src.bridge = edge
				} else {
					src.local = person
				}
				for _, ext := range receiver.GetParameters().HeaderExtensions {
					if ext.URI == "urn:ietf:params:rtp-hdrext:ssrc-audio-level" {
						src.level = uint8(ext.ID)
					}
				}
				inputs[user] = src
				wg.Go(func() { src.readPackets(ctx, packets) })
			}
		}
		for pub := range requested {
			if !seen[pub] {
				delete(requested, pub)
			}
		}
		for user, src := range inputs {
			if !seen[src.pub] || src.pub.TrackRemote() != src.track {
				delete(inputs, user)
				sel.remove(user)
			} else if src.pub.IsMuted() {
				sel.remove(user)
			}
		}
		return true
	}
	wake()
	scan := time.NewTicker(time.Second)
	defer scan.Stop()
	var top []string
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-scan.C:
			wake()
		case <-share.C:
			levels.share(inputs, time.Now())
		case msg := <-reports:
			levels.accept(msg, inputs, time.Now())
		case <-changed:
			if !reconcile() {
				return
			}
		case <-tick.C:
			now := time.Now()
			top = sel.top(now)
			f.dispatch(top, "", nil, now)
		case in := <-packets:
			src := in.src
			if inputs[src.user] == src && !src.pub.IsMuted() {
				now := time.Now()
				sel.push(src.user, &in.packet.Packet, src.level, src.reading(now), now)
				// Не обходим слушателей для каждого из N входных микрофонов.
				if slices.Contains(top, src.user) {
					f.dispatch(nil, src.user, in.packet, now)
				}
			}
			in.packet.release()
		}
	}
}
