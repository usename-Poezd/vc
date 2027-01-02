package main

import (
	"strings"
	"sync"
	"sync/atomic"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/interceptor"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
	"google.golang.org/protobuf/proto"
)

const (
	dependencyDescriptorURI = "https://aomediacodec.github.io/av1-rtp-spec/#dependency-descriptor-rtp-header-extension"
	audioLevelURI           = "urn:ietf:params:rtp-hdrext:ssrc-audio-level"

	errTrackCreate                 = linkFailure("cannot create relayed RTP track")
	errTrackBind                   = linkFailure("cannot bind relayed RTP codec")
	errTrackWrite                  = linkFailure("cannot write relayed RTP")
	errMissingAudioLevel           = linkFailure("destination did not negotiate audio level RTP extension")
	errMissingDependencyDescriptor = linkFailure("destination did not negotiate dependency descriptor RTP extension")
	errRemapAudioLevel             = linkFailure("cannot remap audio level RTP extension")
	errRemapDependencyDescriptor   = linkFailure("cannot remap dependency descriptor RTP extension")
)

func publicationOptions(author string, info *livekit.TrackInfo) *lksdk.TrackPublicationOptions {
	stream := strings.TrimPrefix(info.Stream, author+"/")
	if stream == "" {
		switch info.Source {
		case livekit.TrackSource_SCREEN_SHARE, livekit.TrackSource_SCREEN_SHARE_AUDIO:
			stream = "screen"
		default:
			stream = "camera"
		}
	}
	return &lksdk.TrackPublicationOptions{
		Name: author, Source: info.Source,
		VideoWidth: int(info.Width), VideoHeight: int(info.Height),
		DisableDTX: info.DisableDtx, Stereo: info.Stereo,
		Stream:     author + "/" + stream,
		Encryption: info.Encryption, BackupCodecPolicy: info.BackupCodecPolicy,
	}
}

type extensionRule struct {
	from, to         uint8
	missing, invalid linkFailure
}

type extensionMapper struct {
	rules   []extensionRule
	scratch []rtp.Extension
}

func newExtensionMapper(in, out []webrtc.RTPHeaderExtensionParameter) extensionMapper {
	m := extensionMapper{rules: make([]extensionRule, 0, 2), scratch: make([]rtp.Extension, 0, 2)}
	for _, incoming := range in {
		if incoming.ID <= 0 || incoming.ID > 255 {
			continue
		}
		rule := extensionRule{from: uint8(incoming.ID)}
		switch incoming.URI {
		case audioLevelURI:
			rule.missing, rule.invalid = errMissingAudioLevel, errRemapAudioLevel
		case dependencyDescriptorURI:
			rule.missing, rule.invalid = errMissingDependencyDescriptor, errRemapDependencyDescriptor
		default:
			// MID, RID, transport feedback and other hop-local extensions
			// belong to the destination transport's own interceptors.
			continue
		}
		for _, outgoing := range out {
			if outgoing.URI == incoming.URI && outgoing.ID > 0 && outgoing.ID <= 255 {
				rule.to = uint8(outgoing.ID)
				break
			}
		}
		m.rules = append(m.rules, rule)
	}
	return m
}

// rewrite only replaces the copied header's extension slice. Neither the
// incoming header nor the extension payloads are copied or modified, including
// when the two transports exchange extension IDs.
func (m *extensionMapper) rewrite(header *rtp.Header) error {
	incoming := *header
	profile := uint16(rtp.ExtensionProfileOneByte)
	for _, rule := range m.rules {
		payload := incoming.GetExtension(rule.from)
		if payload == nil {
			continue
		}
		if rule.to == 0 {
			return rule.missing
		}
		if rule.to > 14 || len(payload) == 0 || len(payload) > 16 {
			profile = rtp.ExtensionProfileTwoByte
		}
	}
	header.Extensions = m.scratch[:0]
	header.Extension = false
	header.ExtensionProfile = 0
	for _, rule := range m.rules {
		payload := incoming.GetExtension(rule.from)
		if payload == nil {
			continue
		}
		header.Extension = true
		header.ExtensionProfile = profile
		if err := header.SetExtension(rule.to, payload); err != nil {
			return rule.invalid
		}
	}
	m.scratch = header.Extensions
	return nil
}

type trackBinding struct {
	id          string
	ssrc        uint32
	payloadType uint8
	writer      webrtc.TrackLocalWriter
	mapper      extensionMapper
}

type localTrack struct {
	*webrtc.TrackLocalStaticRTP
	info                 *livekit.TrackInfo
	incoming             []webrtc.RTPHeaderExtensionParameter
	feedback             *feedbackRouter
	requestKeyframe      func()
	wake                 func()
	mu                   sync.Mutex
	binding              *trackBinding
	bound, lost, stopped atomic.Bool
}

func newLocalTrack(codec webrtc.RTPCodecCapability, id, stream string, info *livekit.TrackInfo, incoming []webrtc.RTPHeaderExtensionParameter, feedback *feedbackRouter, requestKeyframe func(), wake func()) (*localTrack, error) {
	track, err := webrtc.NewTrackLocalStaticRTP(codec, id, stream)
	if err != nil {
		return nil, errTrackCreate
	}
	return &localTrack{
		TrackLocalStaticRTP: track, info: info, incoming: incoming,
		feedback: feedback, requestKeyframe: requestKeyframe, wake: wake,
	}, nil
}

func (t *localTrack) retireBinding() {
	if t.binding != nil && t.feedback != nil {
		t.feedback.remove(t.binding, t)
	}
	t.binding = nil
	t.bound.Store(false)
}

func (t *localTrack) Bind(ctx webrtc.TrackLocalContext) (webrtc.RTPCodecParameters, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	codec, err := t.TrackLocalStaticRTP.Bind(ctx)
	if err != nil {
		t.retireBinding()
		t.lost.Store(true)
		t.wake()
		return codec, errTrackBind
	}
	t.retireBinding()
	// A pending SDK PublishTrack may finish after cancellation. Let its Bind
	// succeed so the owner can unpublish the resulting SID normally; it must
	// not reactivate this track or request any upstream keyframes.
	if t.stopped.Load() {
		return codec, nil
	}
	t.binding = &trackBinding{
		id: ctx.ID(), ssrc: uint32(ctx.SSRC()), payloadType: uint8(codec.PayloadType),
		writer: ctx.WriteStream(), mapper: newExtensionMapper(t.incoming, ctx.HeaderExtensions()),
	}
	if t.Kind() == webrtc.RTPCodecTypeVideo {
		if t.feedback != nil {
			t.feedback.add(t.binding, t)
		}
		t.requestKeyframe()
	}
	t.bound.Store(true)
	t.wake()
	return codec, nil
}

func (t *localTrack) Unbind(ctx webrtc.TrackLocalContext) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if b := t.binding; b != nil && b.id == ctx.ID() && b.ssrc == uint32(ctx.SSRC()) {
		t.retireBinding()
		if !t.stopped.Load() {
			t.lost.Store(true)
			t.wake()
		}
	}
	return t.TrackLocalStaticRTP.Unbind(ctx)
}

func (t *localTrack) write(packet *rtp.Packet) (bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	b := t.binding
	if t.stopped.Load() || b == nil {
		return false, nil
	}
	header := packet.Header
	if err := b.mapper.rewrite(&header); err != nil {
		return false, err
	}
	header.SSRC, header.PayloadType = b.ssrc, b.payloadType
	n, err := b.writer.WriteRTP(&header, packet.Payload)
	if err != nil {
		return false, errTrackWrite
	}
	return n > 0 && len(packet.Payload) > 0, nil
}

func (t *localTrack) stop() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.stopped.Store(true)
	t.retireBinding()
}

func (t *localTrack) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.stopped.Swap(true) {
		t.lost.Store(true)
		t.wake()
	}
	t.retireBinding()
	return nil
}

func (t *localTrack) ConfigurePublication(req *livekit.AddTrackRequest) {
	info := t.info
	req.Source, req.Width, req.Height = info.Source, info.Width, info.Height
	req.Stereo, req.DisableDtx = info.Stereo, info.DisableDtx
	req.Muted, req.DisableRed = info.Muted, info.DisableRed
	req.Encryption, req.BackupCodecPolicy = info.Encryption, info.BackupCodecPolicy
	req.AudioFeatures = append([]livekit.AudioTrackFeature(nil), info.AudioFeatures...)
	if t.Kind() == webrtc.RTPCodecTypeVideo {
		layers := info.Layers
		mode := livekit.VideoLayer_MODE_UNUSED
		for _, codec := range info.Codecs {
			if strings.EqualFold(codec.GetMimeType(), t.Codec().MimeType) {
				if len(codec.Layers) != 0 {
					layers = codec.Layers
				}
				mode = codec.VideoLayerMode
				break
			}
		}
		req.Layers = make([]*livekit.VideoLayer, 0, len(layers))
		for _, original := range layers {
			if original == nil {
				continue
			}
			layer := proto.Clone(original).(*livekit.VideoLayer)
			layer.Ssrc, layer.RepairSsrc, layer.Rid = 0, 0, ""
			req.Layers = append(req.Layers, layer)
		}
		// Preserve layer mode even when the source has not declared layers.
		req.SimulcastCodecs = []*livekit.SimulcastCodec{{
			Codec: t.Codec().MimeType, Cid: t.ID(), Layers: req.Layers, VideoLayerMode: mode,
		}}
	}
}

type feedbackTarget struct {
	owner   *localTrack
	binding *trackBinding
}

// One router belongs to one output Room. Each interceptor additionally records
// its own local streams, since the SDK installs this factory on both PCs.
// A subscriber PC receiving an unrelated SSRC must never request a keyframe on
// the publisher PC just because their numerical SSRCs happen to coincide.
type feedbackRouter struct {
	mu      sync.RWMutex
	targets map[uint32]feedbackTarget
}

func newFeedbackRouter() *feedbackRouter {
	return &feedbackRouter{targets: make(map[uint32]feedbackTarget)}
}

func (r *feedbackRouter) NewInterceptor(string) (interceptor.Interceptor, error) {
	return &feedbackInterceptor{router: r, streams: make(map[uint32]string)}, nil
}

func (r *feedbackRouter) add(binding *trackBinding, owner *localTrack) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.targets[binding.ssrc] = feedbackTarget{owner: owner, binding: binding}
}

func (r *feedbackRouter) remove(binding *trackBinding, owner *localTrack) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if target, ok := r.targets[binding.ssrc]; ok && target.owner == owner && target.binding == binding {
		delete(r.targets, binding.ssrc)
	}
}

func (r *feedbackRouter) request(ssrc uint32, id string) {
	r.mu.RLock()
	target, ok := r.targets[ssrc]
	r.mu.RUnlock()
	if !ok || target.binding.id != id {
		return
	}
	t := target.owner
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.stopped.Load() && t.binding == target.binding {
		t.requestKeyframe()
	}
}

type feedbackInterceptor struct {
	interceptor.NoOp
	router  *feedbackRouter
	mu      sync.RWMutex
	streams map[uint32]string
}

func (i *feedbackInterceptor) BindLocalStream(info *interceptor.StreamInfo, writer interceptor.RTPWriter) interceptor.RTPWriter {
	i.mu.Lock()
	i.streams[info.SSRC] = info.ID
	i.mu.Unlock()
	return writer
}

func (i *feedbackInterceptor) UnbindLocalStream(info *interceptor.StreamInfo) {
	i.mu.Lock()
	if i.streams[info.SSRC] == info.ID {
		delete(i.streams, info.SSRC)
	}
	i.mu.Unlock()
}

func (i *feedbackInterceptor) request(ssrc uint32) {
	i.mu.RLock()
	id, ok := i.streams[ssrc]
	i.mu.RUnlock()
	if ok {
		i.router.request(ssrc, id)
	}
}

func (i *feedbackInterceptor) BindRTCPReader(reader interceptor.RTCPReader) interceptor.RTCPReader {
	return interceptor.RTCPReaderFunc(func(buf []byte, attributes interceptor.Attributes) (int, interceptor.Attributes, error) {
		n, attributes, err := reader.Read(buf, attributes)
		if err == nil && n > 0 {
			if packets, parseErr := rtcp.Unmarshal(buf[:n]); parseErr == nil {
				for _, packet := range packets {
					switch p := packet.(type) {
					case *rtcp.PictureLossIndication:
						i.request(p.MediaSSRC)
					case *rtcp.FullIntraRequest:
						for _, entry := range p.FIR {
							i.request(entry.SSRC)
						}
					}
				}
			}
		}
		return n, attributes, err
	})
}

func (i *feedbackInterceptor) Close() error {
	i.mu.Lock()
	clear(i.streams)
	i.mu.Unlock()
	return nil
}

var _ webrtc.TrackLocal = (*localTrack)(nil)
var _ interceptor.Factory = (*feedbackRouter)(nil)
