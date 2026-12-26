package media

import (
	"errors"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/livekit/protocol/livekit"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
	"google.golang.org/protobuf/proto"
)

const dependencyDescriptorURI = "https://aomediacodec.github.io/av1-rtp-spec/#dependency-descriptor-rtp-header-extension"
const audioLevelURI = "urn:ietf:params:rtp-hdrext:ssrc-audio-level"

// Header extension IDs принадлежат конкретному PeerConnection, а не RTP-треку.
// MID/RID и transport-wide feedback нельзя переносить между двумя соединениями.
func hopExtension(uri string) bool {
	switch uri {
	case "urn:ietf:params:rtp-hdrext:sdes:mid", "urn:ietf:params:rtp-hdrext:sdes:rtp-stream-id", "urn:ietf:params:rtp-hdrext:sdes:repaired-rtp-stream-id", "http://www.ietf.org/id/draft-holmer-rmcat-transport-wide-cc-extensions-01", "http://www.webrtc.org/experiments/rtp-hdrext/abs-send-time":
		return true
	default:
		return false
	}
}

type extensionRule struct{ from, to uint8 }

type extensionMapper struct {
	rules             []extensionRule
	ddIn, ddOut       uint8
	audioIn, audioOut uint8
	scratch           []rtp.Extension
}

func newExtensionMapper(in, out []webrtc.RTPHeaderExtensionParameter) extensionMapper {
	m := extensionMapper{rules: make([]extensionRule, 0, len(in)), scratch: make([]rtp.Extension, 0, len(in))}
	for _, incoming := range in {
		if incoming.ID <= 0 || incoming.ID > 255 || hopExtension(incoming.URI) {
			continue
		}
		switch incoming.URI {
		case dependencyDescriptorURI:
			m.ddIn = uint8(incoming.ID)
		case audioLevelURI:
			m.audioIn = uint8(incoming.ID)
		}
		for _, outgoing := range out {
			if incoming.URI == outgoing.URI && outgoing.ID > 0 && outgoing.ID <= 255 {
				m.rules = append(m.rules, extensionRule{uint8(incoming.ID), uint8(outgoing.ID)})
				switch incoming.URI {
				case dependencyDescriptorURI:
					m.ddOut = uint8(outgoing.ID)
				case audioLevelURI:
					m.audioOut = uint8(outgoing.ID)
				}
				break
			}
		}
	}
	return m
}

func (m *extensionMapper) rewrite(packet *rtp.Packet) error {
	incoming := packet.Header
	if m.ddIn != 0 && m.ddOut == 0 && len(incoming.GetExtension(m.ddIn)) != 0 {
		return errors.New("media: destination did not negotiate the received dependency descriptor")
	}
	if m.audioIn != 0 && m.audioOut == 0 && len(incoming.GetExtension(m.audioIn)) != 0 {
		return errors.New("media: destination did not negotiate the received audio level")
	}
	// Отдельный переиспользуемый slice не портит входные payload при перестановке
	// ID (например, 1->2 и 2->1). Сами payload и медиаданные не копируются.
	packet.Extensions = m.scratch[:0]
	packet.Extension = false
	packet.ExtensionProfile = 0
	for _, rule := range m.rules {
		payload := incoming.GetExtension(rule.from)
		if len(payload) == 0 {
			continue
		}
		profile := uint16(rtp.ExtensionProfileOneByte)
		if rule.to > 14 || len(payload) > 16 || packet.ExtensionProfile == rtp.ExtensionProfileTwoByte {
			profile = rtp.ExtensionProfileTwoByte
		}
		if !packet.Extension {
			packet.Extension = true
			packet.ExtensionProfile = profile
		}
		if err := packet.SetExtensionWithProfile(rule.to, payload, profile); err != nil {
			return errors.New("media: cannot remap an RTP header extension")
		}
	}
	m.scratch = packet.Extensions
	return nil
}

type localTrack struct {
	*webrtc.TrackLocalStaticRTP
	info                             *livekit.TrackInfo
	incoming                         []webrtc.RTPHeaderExtensionParameter
	feedback                         *feedbackRouter
	requestKeyframe                  func()
	connected                        func() bool
	mu                               sync.Mutex
	mapper                           extensionMapper
	ssrc                             uint32
	bound, stopped, lost, configured atomic.Bool
}

func newLocalTrack(codec webrtc.RTPCodecCapability, id, stream string, info *livekit.TrackInfo, incoming []webrtc.RTPHeaderExtensionParameter, feedback *feedbackRouter, requestKeyframe func(), connected func() bool) (*localTrack, error) {
	track, err := webrtc.NewTrackLocalStaticRTP(codec, id, stream)
	if err != nil {
		return nil, errors.New("media: cannot create relay RTP track")
	}
	return &localTrack{TrackLocalStaticRTP: track, info: info, incoming: incoming, feedback: feedback, requestKeyframe: requestKeyframe, connected: connected}, nil
}

func (t *localTrack) Bind(ctx webrtc.TrackLocalContext) (webrtc.RTPCodecParameters, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped.Load() {
		return webrtc.RTPCodecParameters{}, errors.New("media: relay track has stopped")
	}
	codec, err := t.TrackLocalStaticRTP.Bind(ctx)
	if err != nil {
		return codec, err
	}
	t.mapper = newExtensionMapper(t.incoming, ctx.HeaderExtensions())
	t.ssrc = uint32(ctx.SSRC())
	if t.Kind() == webrtc.RTPCodecTypeVideo {
		t.feedback.add(t.ssrc, t, t.requestKeyframe)
	}
	t.bound.Store(true)
	// PLI не ждёт первого RTP: иначе поздний зритель может увидеть только delta.
	if t.Kind() == webrtc.RTPCodecTypeVideo {
		t.requestKeyframe()
	}
	return codec, nil
}

func (t *localTrack) Unbind(ctx webrtc.TrackLocalContext) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.feedback.remove(t.ssrc, t)
	t.bound.Store(false)
	if !t.stopped.Load() {
		t.lost.Store(true)
	}
	return t.TrackLocalStaticRTP.Unbind(ctx)
}

func (t *localTrack) write(packet *rtp.Packet, muted bool) (bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped.Load() || !t.bound.Load() || muted || !t.connected() {
		return false, nil
	}
	if err := t.mapper.rewrite(packet); err != nil {
		return false, err
	}
	if err := t.TrackLocalStaticRTP.WriteRTP(packet); err != nil {
		return false, errors.New("media: cannot write relayed RTP")
	}
	return true, nil
}

// stop вызывается владельцем до UnpublishTrack/Disconnect, в отличие от
// неожиданного CloseTrack со стороны SDK (удаление публикации на сервере).
func (t *localTrack) stop() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.stopped.Store(true)
	t.feedback.remove(t.ssrc, t)
}

func (t *localTrack) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.stopped.Swap(true) {
		t.lost.Store(true)
	}
	t.feedback.remove(t.ssrc, t)
	return nil
}

// ConfigurePublication — узкий hook SDK build overlay. Без него SDK объявляет
// единственный HIGH слой, что теряет SVC metadata и мешает выбору слоёв на Edge.
func (t *localTrack) ConfigurePublication(req *livekit.AddTrackRequest) {
	req.Muted = t.info.Muted
	req.DisableRed = t.info.DisableRed
	req.AudioFeatures = append([]livekit.AudioTrackFeature(nil), t.info.AudioFeatures...)
	if t.Kind() == webrtc.RTPCodecTypeVideo {
		layers := t.info.Layers
		mode := livekit.VideoLayer_MODE_UNUSED
		for _, codec := range t.info.Codecs {
			if strings.EqualFold(codec.MimeType, t.Codec().MimeType) {
				if len(codec.Layers) != 0 {
					layers = codec.Layers
				}
				mode = codec.VideoLayerMode
				break
			}
		}
		if len(layers) != 0 {
			req.Layers = make([]*livekit.VideoLayer, 0, len(layers))
			for _, original := range layers {
				if original == nil {
					continue
				}
				layer := proto.Clone(original).(*livekit.VideoLayer)
				// Новые transport SSRC и RID назначает Pion, не upstream SFU.
				layer.Ssrc, layer.RepairSsrc, layer.Rid = 0, 0, ""
				req.Layers = append(req.Layers, layer)
			}
			req.SimulcastCodecs = []*livekit.SimulcastCodec{{Codec: t.Codec().MimeType, Cid: t.ID(), Layers: req.Layers, VideoLayerMode: mode}}
		}
	}
	t.configured.Store(true)
}
