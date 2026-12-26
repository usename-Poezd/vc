package media

import (
	"bytes"
	"testing"

	"github.com/livekit/protocol/livekit"
	"github.com/pion/interceptor"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

func extension(id int, uri string) webrtc.RTPHeaderExtensionParameter {
	return webrtc.RTPHeaderExtensionParameter{ID: id, URI: uri}
}

func packetWithExtensions(t *testing.T, extensions map[uint8][]byte) *rtp.Packet {
	t.Helper()
	packet := &rtp.Packet{Header: rtp.Header{Version: 2, Marker: true, SequenceNumber: 65535, Timestamp: 90000, SSRC: 100, PayloadType: 96}, Payload: []byte{0x8c, 1, 2, 3}}
	for id, payload := range extensions {
		profile := uint16(rtp.ExtensionProfileOneByte)
		if id > 14 || len(payload) > 16 || packet.ExtensionProfile == rtp.ExtensionProfileTwoByte {
			profile = rtp.ExtensionProfileTwoByte
		}
		if !packet.Extension {
			packet.Extension = true
			packet.ExtensionProfile = profile
		}
		if err := packet.SetExtensionWithProfile(id, payload, profile); err != nil {
			t.Fatal(err)
		}
	}
	return packet
}

func TestExtensionRemapPreservesDDAndAvoidsIDCollisions(t *testing.T) {
	const audioLevel = "urn:ietf:params:rtp-hdrext:ssrc-audio-level"
	mapper := newExtensionMapper([]webrtc.RTPHeaderExtensionParameter{extension(1, dependencyDescriptorURI), extension(2, audioLevel)}, []webrtc.RTPHeaderExtensionParameter{extension(2, dependencyDescriptorURI), extension(1, audioLevel)})
	for _, dd := range [][]byte{{0x80, 2, 3}, bytes.Repeat([]byte{0x42}, 32), {1, 2}} {
		packet := packetWithExtensions(t, map[uint8][]byte{1: dd, 2: {0x8a}})
		payload := packet.Payload
		if err := mapper.rewrite(packet); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(packet.GetExtension(2), dd) || !bytes.Equal(packet.GetExtension(1), []byte{0x8a}) {
			t.Fatal("swapping negotiated IDs corrupted a header extension")
		}
		if &packet.Payload[0] != &payload[0] || packet.SequenceNumber != 65535 || packet.Timestamp != 90000 || !packet.Marker {
			t.Fatal("relay copied media payload or changed RTP timing")
		}
		encoded, err := packet.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		var decoded rtp.Packet
		if err := decoded.Unmarshal(encoded); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(decoded.GetExtension(2), dd) {
			t.Fatal("dependency descriptor was not serialized with a valid extension profile")
		}
	}
}

func TestRemapStripsHopExtensionsInsteadOfLeakingTransportState(t *testing.T) {
	const mid = "urn:ietf:params:rtp-hdrext:sdes:mid"
	const twcc = "http://www.ietf.org/id/draft-holmer-rmcat-transport-wide-cc-extensions-01"
	const unknown = "https://example.invalid/unnegotiated"
	mapper := newExtensionMapper([]webrtc.RTPHeaderExtensionParameter{extension(1, mid), extension(2, twcc), extension(3, unknown)}, []webrtc.RTPHeaderExtensionParameter{extension(1, mid), extension(2, twcc)})
	packet := packetWithExtensions(t, map[uint8][]byte{1: {'a'}, 2: {1, 2}, 3: {9}})
	if err := mapper.rewrite(packet); err != nil {
		t.Fatal(err)
	}
	if packet.Extension || len(packet.Extensions) != 0 {
		t.Fatal("upstream MID/TWCC/unnegotiated extension leaked into edge connection")
	}
}

func TestDependencyDescriptorIsOptionalButNeverSilentlyDiscarded(t *testing.T) {
	mapper := newExtensionMapper([]webrtc.RTPHeaderExtensionParameter{extension(3, dependencyDescriptorURI)}, nil)
	withoutDD := packetWithExtensions(t, nil)
	if err := mapper.rewrite(withoutDD); err != nil {
		t.Fatalf("VP9 payload SVC without DD must work: %v", err)
	}
	withDD := packetWithExtensions(t, map[uint8][]byte{3: {0x80, 1, 2}})
	if err := mapper.rewrite(withDD); err == nil {
		t.Fatal("received dependency descriptor was silently discarded")
	}
}

func TestRemapUsesTwoByteProfileForLargeNegotiatedID(t *testing.T) {
	mapper := newExtensionMapper([]webrtc.RTPHeaderExtensionParameter{extension(1, dependencyDescriptorURI)}, []webrtc.RTPHeaderExtensionParameter{extension(24, dependencyDescriptorURI)})
	packet := packetWithExtensions(t, map[uint8][]byte{1: {1}})
	if err := mapper.rewrite(packet); err != nil {
		t.Fatal(err)
	}
	if packet.ExtensionProfile != rtp.ExtensionProfileTwoByte || !bytes.Equal(packet.GetExtension(24), []byte{1}) {
		t.Fatal("large extension ID was encoded using an invalid one-byte profile")
	}
}

type captureWriter struct {
	packets        int
	header         rtp.Header
	payload        []byte
	payloadAddress *byte
}

func (w *captureWriter) WriteRTP(header *rtp.Header, payload []byte) (int, error) {
	w.packets++
	w.header = header.Clone()
	w.payload = append(w.payload[:0], payload...)
	if len(payload) != 0 {
		w.payloadAddress = &payload[0]
	}
	return len(payload), nil
}
func (w *captureWriter) Write([]byte) (int, error) { panic("unexpected serialized RTP write") }

type trackContext struct {
	codec      webrtc.RTPCodecParameters
	extensions []webrtc.RTPHeaderExtensionParameter
	writer     *captureWriter
}

func (c *trackContext) CodecParameters() []webrtc.RTPCodecParameters {
	return []webrtc.RTPCodecParameters{c.codec}
}
func (c *trackContext) HeaderExtensions() []webrtc.RTPHeaderExtensionParameter { return c.extensions }
func (*trackContext) SSRC() webrtc.SSRC                                        { return 200 }
func (*trackContext) SSRCRetransmission() webrtc.SSRC                          { return 201 }
func (*trackContext) SSRCForwardErrorCorrection() webrtc.SSRC                  { return 0 }
func (c *trackContext) WriteStream() webrtc.TrackLocalWriter                   { return c.writer }
func (*trackContext) ID() string                                               { return "edge-track" }
func (*trackContext) RTCPReader() interceptor.RTCPReader                       { return nil }

func TestBoundRelayPreservesCodecRTPAndStopsOnUnpublish(t *testing.T) {
	for _, codec := range []webrtc.RTPCodecCapability{{MimeType: webrtc.MimeTypeVP9, ClockRate: 90000, SDPFmtpLine: "profile-id=0"}, {MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2, SDPFmtpLine: "minptime=10;useinbandfec=1"}} {
		t.Run(codec.MimeType, func(t *testing.T) {
			router := &feedbackRouter{targets: make(map[uint32]feedbackTarget)}
			connected := true
			track, err := newLocalTrack(codec, "upstream-track", "speaker", &livekit.TrackInfo{}, nil, router, func() {}, func() bool { return connected })
			if err != nil {
				t.Fatal(err)
			}
			writer := &captureWriter{}
			binding := &trackContext{codec: webrtc.RTPCodecParameters{RTPCodecCapability: codec, PayloadType: 111}, writer: writer}
			packet := packetWithExtensions(t, nil)
			if sent, err := track.write(packet, false); err != nil || sent {
				t.Fatal("unbound track claimed to forward media")
			}
			if _, err := track.Bind(binding); err != nil {
				t.Fatal(err)
			}
			if got := track.Codec(); got.MimeType != codec.MimeType || got.ClockRate != codec.ClockRate || got.Channels != codec.Channels || got.SDPFmtpLine != codec.SDPFmtpLine {
				t.Fatal("negotiated Opus/VP9 parameters changed")
			}
			if sent, err := track.write(packet, true); err != nil || sent || writer.packets != 0 {
				t.Fatal("muted track forwarded RTP")
			}
			connected = false
			if sent, err := track.write(packet, false); err != nil || sent || writer.packets != 0 {
				t.Fatal("disconnected transport claimed to forward media")
			}
			connected = true
			if sent, err := track.write(packet, false); err != nil || !sent {
				t.Fatalf("active track did not forward: %v", err)
			}
			if writer.header.SSRC != 200 || writer.header.PayloadType != 111 || writer.header.SequenceNumber != packet.SequenceNumber || writer.header.Timestamp != packet.Timestamp || !writer.header.Marker || !bytes.Equal(writer.payload, packet.Payload) || writer.payloadAddress != &packet.Payload[0] {
				t.Fatal("relay changed RTP content/timing or failed to translate transport SSRC/PT")
			}
			track.stop()
			if err := track.Unbind(binding); err != nil {
				t.Fatal(err)
			}
			if track.lost.Load() {
				t.Fatal("intentional unpublication was reported as transport loss")
			}
			if sent, err := track.write(packet, false); err != nil || sent || writer.packets != 1 {
				t.Fatal("retired track continued publishing RTP")
			}
		})
	}
}

func TestTwoHopOpusPreservesAudioLevelAndPayload(t *testing.T) {
	codec := webrtc.RTPCodecCapability{
		MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2,
		SDPFmtpLine: "minptime=10;useinbandfec=1;stereo=1",
	}
	packet := packetWithExtensions(t, map[uint8][]byte{1: {0x8a}})
	packet.Payload = []byte{0xf8, 0xff, 0xfe}
	originalPayload := packet.Payload
	for _, hop := range []struct{ in, out int }{{1, 7}, {7, 3}} {
		router := &feedbackRouter{targets: make(map[uint32]feedbackTarget)}
		track, err := newLocalTrack(codec, "microphone", "speaker", &livekit.TrackInfo{Source: livekit.TrackSource_MICROPHONE}, []webrtc.RTPHeaderExtensionParameter{extension(hop.in, audioLevelURI)}, router, func() {}, func() bool { return true })
		if err != nil {
			t.Fatal(err)
		}
		writer := &captureWriter{}
		binding := &trackContext{
			codec:      webrtc.RTPCodecParameters{RTPCodecCapability: codec, PayloadType: 111},
			extensions: []webrtc.RTPHeaderExtensionParameter{extension(hop.out, audioLevelURI)},
			writer:     writer,
		}
		if _, err := track.Bind(binding); err != nil {
			t.Fatal(err)
		}
		if written, err := track.write(packet, false); err != nil || !written {
			t.Fatalf("Opus relay did not forward: written=%v, err=%v", written, err)
		}
		if !bytes.Equal(writer.header.GetExtension(uint8(hop.out)), []byte{0x8a}) ||
			len(writer.header.Extensions) != 1 || writer.header.SequenceNumber != 65535 ||
			writer.header.Timestamp != 90000 || !bytes.Equal(writer.payload, originalPayload) ||
			writer.payloadAddress != &originalPayload[0] {
			t.Fatal("bridge hop changed Opus timing/payload or lost RFC6464 V/level")
		}
		packet = &rtp.Packet{Header: writer.header, Payload: originalPayload}
		track.stop()
		if err := track.Unbind(binding); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAudioLevelCannotBeSilentlyDiscarded(t *testing.T) {
	mapper := newExtensionMapper([]webrtc.RTPHeaderExtensionParameter{extension(1, audioLevelURI)}, nil)
	if err := mapper.rewrite(packetWithExtensions(t, nil)); err != nil {
		t.Fatalf("packet without optional audio level failed: %v", err)
	}
	if err := mapper.rewrite(packetWithExtensions(t, map[uint8][]byte{1: {0x8a}})); err == nil {
		t.Fatal("negotiation mismatch silently discarded RFC6464 audio level")
	}
}

func TestBidirectionalFeedbackUsesSeparateTransportSSRCNamespaces(t *testing.T) {
	origin, edge := &feedbackRouter{targets: make(map[uint32]feedbackTarget)}, &feedbackRouter{targets: make(map[uint32]feedbackTarget)}
	originPLI, edgePLI := 0, 0
	originTrack, edgeTrack := &localTrack{}, &localTrack{}
	origin.add(200, originTrack, func() { originPLI++ })
	edge.add(200, edgeTrack, func() { edgePLI++ })
	origin.route([]rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: 200}})
	if originPLI != 1 || edgePLI != 0 {
		t.Fatal("origin PLI was routed to the other SFU")
	}
	edge.route([]rtcp.Packet{&rtcp.FullIntraRequest{FIR: []rtcp.FIREntry{{SSRC: 200}}}})
	if originPLI != 1 || edgePLI != 1 {
		t.Fatal("edge FIR was routed to the other SFU")
	}
	origin.remove(200, originTrack)
	edge.route([]rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: 200}})
	if originPLI != 1 || edgePLI != 2 {
		t.Fatal("retiring one direction broke feedback in the other")
	}
}

func TestUnexpectedSDKCloseIsDetected(t *testing.T) {
	track := &localTrack{feedback: &feedbackRouter{targets: make(map[uint32]feedbackTarget)}}
	if err := track.Close(); err != nil {
		t.Fatal(err)
	}
	if !track.lost.Load() || !track.stopped.Load() {
		t.Fatal("unexpected server unpublish left a ready but silent relay")
	}
}

func TestConfigurePublicationKeepsScalableLayersWithoutUpstreamSSRC(t *testing.T) {
	info := &livekit.TrackInfo{Muted: true, Codecs: []*livekit.SimulcastCodecInfo{
		{MimeType: "video/vp8", Layers: []*livekit.VideoLayer{{Quality: livekit.VideoQuality_HIGH, Width: 320, Height: 180}}},
		{MimeType: "video/vp9", VideoLayerMode: livekit.VideoLayer_MULTIPLE_SPATIAL_LAYERS_PER_STREAM, Layers: []*livekit.VideoLayer{
			{Quality: livekit.VideoQuality_LOW, Width: 320, Height: 180, SpatialLayer: 0, Ssrc: 11, RepairSsrc: 12, Rid: "q"},
			{Quality: livekit.VideoQuality_HIGH, Width: 1280, Height: 720, SpatialLayer: 2, Ssrc: 11, RepairSsrc: 12, Rid: "f", Bitrate: 1800000},
		}},
	}}
	track, err := newLocalTrack(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP9, ClockRate: 90000}, "local-track", "speaker", info, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	req := &livekit.AddTrackRequest{}
	track.ConfigurePublication(req)
	if !req.Muted || len(req.SimulcastCodecs) != 1 || req.SimulcastCodecs[0].VideoLayerMode != livekit.VideoLayer_MULTIPLE_SPATIAL_LAYERS_PER_STREAM || req.SimulcastCodecs[0].Cid != "local-track" || len(req.Layers) != 2 {
		t.Fatal("SVC topology or initial mute state was not advertised")
	}
	if req.Layers[1].Width != 1280 || req.Layers[1].Height != 720 || req.Layers[1].SpatialLayer != 2 || req.Layers[1].Bitrate != 1800000 {
		t.Fatal("selected codec layer dimensions/spatial index/bitrate changed")
	}
	for _, layer := range req.Layers {
		if layer.Ssrc != 0 || layer.RepairSsrc != 0 || layer.Rid != "" {
			t.Fatal("upstream SSRC/RID leaked into edge publication")
		}
	}
	req.Layers[1].Width = 640
	if info.Codecs[1].Layers[1].Width != 1280 || info.Codecs[1].Layers[1].Ssrc != 11 {
		t.Fatal("edge publication mutated upstream metadata")
	}
}

func TestConfigurePublicationKeepsOpusFeatures(t *testing.T) {
	info := &livekit.TrackInfo{DisableRed: true, AudioFeatures: []livekit.AudioTrackFeature{livekit.AudioTrackFeature(1)}}
	track, err := newLocalTrack(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000}, "audio", "speaker", info, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	req := &livekit.AddTrackRequest{}
	track.ConfigurePublication(req)
	if !req.DisableRed || len(req.AudioFeatures) != 1 || req.AudioFeatures[0] != info.AudioFeatures[0] || len(req.SimulcastCodecs) != 0 {
		t.Fatal("Opus feature signaling was not preserved")
	}
	req.AudioFeatures[0] = livekit.AudioTrackFeature(99)
	if info.AudioFeatures[0] != livekit.AudioTrackFeature(1) {
		t.Fatal("edge publication aliases upstream audio features")
	}
}
