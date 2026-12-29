package rtc

import (
	"encoding/json"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/transport/v5/packetio"
	"github.com/pion/webrtc/v4"
	"google.golang.org/protobuf/proto"

	"github.com/livekit/livekit-server/pkg/audio"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/livekit-server/pkg/sfu/rtpstats"
	"github.com/livekit/livekit-server/pkg/telemetry/prometheus"
	util "github.com/livekit/mediatransportutil"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/utils"
	"github.com/livekit/protocol/utils/guid"
	"github.com/livekit/protocol/utils/mono"
)

// Сессия принадлежит одному транспорту. Её издатель и треки не попадают
// в Room.participants, RoomTrackManager и обычный поиск подписок.
type slotSession struct {
	owner                *ParticipantImpl
	publisher            *livekit.ParticipantInfo
	listener             *audio.Listener
	tracks               [audio.SlotCount]*slotTrack
	mu                   sync.Mutex
	subscribed, disabled [audio.SlotCount]bool
	mapsReady            bool
}

func sessionFor(participant types.LocalParticipant) *slotSession {
	if p, ok := participant.(*ParticipantImpl); ok {
		return p.slots.Load()
	}
	return nil
}

// join вызывается до SendJoinResponse: клиент сразу узнает о пяти треках.
func (r *slotRoom) join(participant types.LocalParticipant, auto bool, response *livekit.JoinResponse) error {
	if r == nil || !validID(string(participant.Identity())) || !participant.CanSubscribe() {
		return nil
	}

	p := participant.(*ParticipantImpl)
	pub := &livekit.ParticipantInfo{
		Sid: guid.New(utils.ParticipantPrefix), Identity: "audio:slots", State: livekit.ParticipantInfo_ACTIVE,
		Version: 1, IsPublisher: true, JoinedAt: time.Now().Unix(),
		Permission: &livekit.ParticipantPermission{CanPublish: true, CanPublishData: true},
	}

	// Пять локальных треков добавляются непосредственно к транспорту участника.
	s := &slotSession{owner: p, publisher: pub}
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

	// Привязываем персональный listener к реальным исходящим RTP-трекам.
	s.listener = r.router.AddListener(string(p.Identity()), s.write, s.sendMap)
	for i := range s.tracks {
		s.subscribed[i] = auto
	}
	s.listener.Enable(s.enabledLocked())

	p.slots.Store(s)

	// Закрытие участника инвалидирует сессию и освобождает очередь.
	p.AddOnClose("audio:slots", func(types.LocalParticipant) {
		p.slots.CompareAndSwap(s, nil)
		s.listener.Close()
		if n := s.listener.Dropped(); n != 0 {
			p.GetLogger().Warnw("audio slot queue drops", nil, "packets", n)
		}
	})

	s.startMaps()
	response.OtherParticipants = append(response.OtherParticipants, pub)
	return nil
}

func (s *slotSession) write(i int, pkt *rtp.Packet, sequence, timestamp uint64) {
	if s.owner.CanSubscribe() && !s.owner.IsClosed() {
		s.tracks[i].write(pkt, sequence, timestamp)
	}
}

// sendMap сообщает одному клиенту соответствие slot index → ID автора.
// Карта является снимком, а не журналом смены спикеров.
func (s *slotSession) sendMap(sources [audio.SlotCount]string) {
	if !s.owner.CanSubscribe() || s.owner.IsClosed() {
		return
	}

	data, _ := json.Marshal(struct {
		Sources [audio.SlotCount]string `json:"sources"`
	}{sources})
	topic := "audio.slots"
	pub := s.publisher
	dp := &livekit.DataPacket{
		Kind: livekit.DataPacket_RELIABLE, ParticipantIdentity: pub.Identity, ParticipantSid: pub.Sid,
		Value: &livekit.DataPacket_User{User: &livekit.UserPacket{
			ParticipantIdentity: pub.Identity, ParticipantSid: pub.Sid, Topic: &topic, Payload: data,
		}},
	}

	raw, err := proto.Marshal(dp)
	if err == nil {
		// Личная карта не попадает в кэш повторной доставки комнаты.
		err = s.owner.SendDataMessage(dp.Kind, raw, livekit.ParticipantID(pub.Sid), 0)
	}
	if err != nil {
		s.owner.GetLogger().Warnw("could not send audio slot map", err)
	}
}

// ACTIVE может предшествовать открытию reliable. Проверяем готовность как
// после установки сессии, так и после replayJoiningReliableMessages.
func (s *slotSession) startMaps() {
	p := s.owner
	p.reliableDataInfo.joiningMessageLock.Lock()
	ready := p.reliableDataInfo.canWriteReliable
	p.reliableDataInfo.joiningMessageLock.Unlock()

	if !ready || p.State() != livekit.ParticipantInfo_ACTIVE {
		return
	}

	s.mu.Lock()
	if !s.mapsReady {
		s.mapsReady = true
		s.listener.Refresh()
	}
	s.mu.Unlock()
}

// resume запрашивает снимок карты при восстановлении signaling.
func (s *slotSession) resume() {
	s.mu.Lock()
	if s.mapsReady {
		s.listener.Refresh()
	}
	s.mu.Unlock()
}

// enabledLocked объединяет два независимых клиентских состояния: подписку
// на слот и его отключение через UpdateTrackSettings.
func (s *slotSession) enabledLocked() (enabled [audio.SlotCount]bool) {
	for i := range enabled {
		enabled[i] = s.subscribed[i] && !s.disabled[i]
	}
	return
}

func listed[T ~string](sid string, ids []T, groups []*livekit.ParticipantTracks) bool {
	if slices.Contains(ids, T(sid)) {
		return true
	}
	for _, group := range groups {
		if slices.Contains(group.TrackSids, sid) {
			return true
		}
	}
	return false
}

// SyncState перечисляет исключения из autoSubscribe. Применяем их вместе
// с disabled до обычного обработчика подписок. Карту уже запросил Resume.
func (s *slotSession) sync(state *livekit.SyncState) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i, track := range s.publisher.Tracks {
		if sub := state.Subscription; sub != nil {
			s.subscribed[i] = listed(track.Sid, sub.TrackSids, sub.ParticipantTracks) == sub.Subscribe
		}
		s.disabled[i] = slices.Contains(state.TrackSidsDisabled, track.Sid)
	}
	s.listener.Enable(s.enabledLocked())
}

// subscribe применяется при обычном запросе подписки из Room.
func (s *slotSession) subscribe(ids []livekit.TrackID, groups []*livekit.ParticipantTracks, subscribe bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	changed := false
	for i, track := range s.publisher.Tracks {
		if s.subscribed[i] != subscribe && listed(track.Sid, ids, groups) {
			s.subscribed[i] = subscribe
			changed = true
		}
	}

	if changed {
		s.listener.Enable(s.enabledLocked())
	}
}

// update обрабатывает запросы SDK для SID личных слотов.
// false оставляет обработку обычному SubscriptionManager.
func (s *slotSession) update(id livekit.TrackID, subscribe bool, settings *livekit.UpdateTrackSettings) bool {
	if s == nil {
		return false
	}
	for i, track := range s.publisher.Tracks {
		if track.Sid != string(id) {
			continue
		}
		s.mu.Lock()
		defer s.mu.Unlock()

		if settings != nil {
			if s.disabled[i] == settings.Disabled {
				return true
			}
			// LiveKit передаёт один и тот же запрос для каждого SID в списке.
			for j, t := range s.publisher.Tracks {
				if j == i || slices.Contains(settings.TrackSids, t.Sid) {
					s.disabled[j] = settings.Disabled
				}
			}
		} else {
			if s.subscribed[i] == subscribe {
				return true
			}
			s.subscribed[i] = subscribe
		}

		s.listener.Enable(s.enabledLocked())
		return true
	}
	return false
}

// Перехватываем только SID личных слотов. Остальные SID, включая чужие слоты,
// по-прежнему требуют настоящей публикации.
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

// У слота нет исходного sender report: часы RTP принадлежат слоту, а не автору.
// Используем обычные буфер RTCP и обработчик отчётов исходящих треков.
type slotTrack struct {
	*webrtc.TrackLocalStaticRTP
	owner  *ParticipantImpl
	mu     sync.Mutex
	ssrc   uint32
	reader *buffer.RTCPReader
	stats  *rtpstats.RTPStatsSender
	stamp  uint64
	at     int64
}

// Bind вызывается Pion при привязке локального трека к RTP-транспорту.
// Здесь появляются фактический SSRC и состояние отправителя RTCP.
func (t *slotTrack) Bind(ctx webrtc.TrackLocalContext) (webrtc.RTPCodecParameters, error) {
	codec, err := t.TrackLocalStaticRTP.Bind(ctx)
	if err != nil {
		return codec, err
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	ssrc := uint32(ctx.SSRC())
	t.ssrc = ssrc
	stats := rtpstats.NewRTPStatsSender(rtpstats.RTPStatsParams{}, 512)
	stats.SetLogger(t.owner.GetLogger())
	stats.SetClockRate(codec.ClockRate)
	t.stats = stats
	t.stamp, t.at = 0, 0

	// RR этого SSRC обновляет оценку media RTT участника.
	if rr, ok := t.owner.GetBufferFactory().GetOrNew(packetio.RTCPBufferPacket, ssrc).(*buffer.RTCPReader); ok {
		t.reader = rr
		rr.OnPacket(func(data []byte) {
			pkts, err := rtcp.Unmarshal(data)
			if err != nil {
				return
			}
			for _, pkt := range pkts {
				if report, ok := pkt.(*rtcp.ReceiverReport); ok {
					for _, block := range report.Reports {
						if block.SSRC == ssrc {
							if rtt, changed := stats.UpdateFromReceiverReport(block); changed {
								t.owner.UpdateMediaRTT(rtt)
							}
						}
					}
				}
			}
		})
	}
	return codec, nil
}

// Unbind отсоединяет обработчик RTCP и убирает статистику старого binding.
func (t *slotTrack) Unbind(ctx webrtc.TrackLocalContext) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.reader != nil {
		t.reader.OnPacket(nil)
		t.reader = nil
	}
	t.stats = nil
	return t.TrackLocalStaticRTP.Unbind(ctx)
}

// write отправляет уже переписанный RTP и учитывает успешную запись в статистике.
func (t *slotTrack) write(pkt *rtp.Packet, sequence, timestamp uint64) {
	t.mu.Lock()
	stats := t.stats
	t.mu.Unlock()

	// Не держим mutex во время вызова Pion.
	if stats == nil || t.WriteRTP(pkt) != nil {
		return
	}

	// Пакет учитываем только в том binding, в котором начинали запись.
	t.mu.Lock()
	if t.stats == stats {
		t.at, t.stamp = mono.UnixNano(), timestamp
		stats.Update(t.at, sequence, timestamp, pkt.Marker, pkt.Header.MarshalSize(), len(pkt.Payload), 0, false)
	}
	t.mu.Unlock()

	country := t.owner.GetCountry()
	prometheus.IncrementPackets(country, prometheus.Outgoing, 1, false)
	prometheus.IncrementBytes(country, prometheus.Outgoing, uint64(pkt.MarshalSize()), false)
}

// report формирует SR на основе выходных часов слота, а не часов микрофона.
func (t *slotTrack) report() *rtcp.SenderReport {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stats == nil || t.at == 0 {
		return nil
	}

	ref := &livekit.RTCPSenderReportState{
		At: t.at, AtAdjusted: t.at, NtpTimestamp: uint64(util.ToNtpTime(time.Unix(0, t.at))),
		RtpTimestamp: uint32(t.stamp), RtpTimestampExt: t.stamp,
	}
	return t.stats.GetRtcpSenderReport(t.ssrc, ref, 0, false)
}

// reports добавляет SR и SDES слотов к штатной RTCP рассылке LiveKit.
func (s *slotSession) reports() (packets []rtcp.Packet, chunks []rtcp.SourceDescriptionChunk) {
	for _, t := range s.tracks {
		if sr := t.report(); sr != nil {
			packets = append(packets, sr)
			chunks = append(chunks, rtcp.SourceDescriptionChunk{Source: sr.SSRC, Items: []rtcp.SourceDescriptionItem{
				{Type: rtcp.SDESCNAME, Text: t.StreamID()},
			}})
		}
	}
	return
}
