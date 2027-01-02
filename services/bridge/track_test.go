package main

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"

	"github.com/livekit/protocol/livekit"
	"github.com/pion/interceptor"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
	"google.golang.org/protobuf/proto"
)

type trackTestWriter struct {
	zero bool
	err  error
	wire [][]byte
}

func (w *trackTestWriter) WriteRTP(header *rtp.Header, payload []byte) (int, error) {
	if w.err != nil {
		return 0, w.err
	}
	if w.zero {
		return 0, nil
	}
	packet := rtp.Packet{Header: *header, Payload: payload}
	wire, err := packet.Marshal()
	if err != nil {
		return 0, err
	}
	w.wire = append(w.wire, wire)
	return len(wire), nil
}

func (w *trackTestWriter) Write([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

type trackTestContext struct {
	id         string
	ssrc       webrtc.SSRC
	codecs     []webrtc.RTPCodecParameters
	extensions []webrtc.RTPHeaderExtensionParameter
	writer     *trackTestWriter
}

func (c *trackTestContext) ID() string                                   { return c.id }
func (c *trackTestContext) SSRC() webrtc.SSRC                            { return c.ssrc }
func (c *trackTestContext) SSRCRetransmission() webrtc.SSRC              { return 0 }
func (c *trackTestContext) SSRCForwardErrorCorrection() webrtc.SSRC      { return 0 }
func (c *trackTestContext) CodecParameters() []webrtc.RTPCodecParameters { return c.codecs }
func (c *trackTestContext) HeaderExtensions() []webrtc.RTPHeaderExtensionParameter {
	return c.extensions
}
func (c *trackTestContext) WriteStream() webrtc.TrackLocalWriter { return c.writer }
func (c *trackTestContext) RTCPReader() interceptor.RTCPReader   { return nil }

func trackTestCodec() webrtc.RTPCodecCapability {
	return webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP9, ClockRate: 90000}
}

func trackTestBinding(id string, ssrc uint32, extensions ...webrtc.RTPHeaderExtensionParameter) *trackTestContext {
	return &trackTestContext{
		id: id, ssrc: webrtc.SSRC(ssrc), writer: &trackTestWriter{}, extensions: extensions,
		codecs: []webrtc.RTPCodecParameters{{RTPCodecCapability: trackTestCodec(), PayloadType: 120}},
	}
}

func trackTestNew(t *testing.T, info *livekit.TrackInfo, incoming []webrtc.RTPHeaderExtensionParameter, router *feedbackRouter, pli, wake func()) *localTrack {
	t.Helper()
	track, err := newLocalTrack(trackTestCodec(), "unique-cid", "Alice", info, incoming, router, pli, wake)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(track.stop)
	return track
}

func trackTestBind(t *testing.T, track *localTrack, ctx *trackTestContext) {
	t.Helper()
	codec, err := track.Bind(ctx)
	if err != nil || codec.PayloadType != 120 {
		t.Fatalf("Bind = %v, %v", codec, err)
	}
}

func trackTestPacket() *rtp.Packet {
	return &rtp.Packet{Header: rtp.Header{
		Version: 2, SSRC: 55, PayloadType: 98, SequenceNumber: 65535,
		Timestamp: 0xfedcba98, Marker: true, CSRC: []uint32{11, 12},
	}, Payload: []byte{0x81, 0x02, 0x03}}
}

func trackTestDecode(t *testing.T, wire []byte) *rtp.Packet {
	t.Helper()
	packet := &rtp.Packet{}
	if err := packet.Unmarshal(wire); err != nil {
		t.Fatal(err)
	}
	return packet
}

func TestLocalTrackRewritesExtensionsAndPreservesRTP(t *testing.T) {
	incoming := []webrtc.RTPHeaderExtensionParameter{
		{URI: audioLevelURI, ID: 1}, {URI: dependencyDescriptorURI, ID: 2},
		{URI: "urn:ietf:params:rtp-hdrext:sdes:mid", ID: 3},
		{URI: "urn:ietf:params:rtp-hdrext:sdes:rtp-stream-id", ID: 4},
		{URI: "urn:ietf:params:rtp-hdrext:sdes:repaired-rtp-stream-id", ID: 5},
		{URI: "http://www.ietf.org/id/draft-holmer-rmcat-transport-wide-cc-extensions-01", ID: 6},
		{URI: "http://www.webrtc.org/experiments/rtp-hdrext/abs-send-time", ID: 7},
	}
	outgoing := append([]webrtc.RTPHeaderExtensionParameter(nil), incoming...)
	outgoing[0].ID, outgoing[1].ID = 2, 1
	track := trackTestNew(t, &livekit.TrackInfo{}, incoming, newFeedbackRouter(), func() {}, func() {})
	ctx := trackTestBinding("publisher", 123, outgoing...)
	trackTestBind(t, track, ctx)
	packet := trackTestPacket()
	packet.Header.Padding, packet.Header.PaddingSize = true, 7
	packet.Extension, packet.ExtensionProfile = true, rtp.ExtensionProfileTwoByte
	dd := bytes.Repeat([]byte{0x42}, 32)
	for id, payload := range map[uint8][]byte{1: {0xa1}, 2: dd, 3: {1}, 4: {2}, 5: {3}, 6: {4}, 7: {5}} {
		if err := packet.SetExtension(id, payload); err != nil {
			t.Fatal(err)
		}
	}
	before, err := packet.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		written, err := track.write(packet)
		if err != nil || !written {
			t.Fatalf("write = %v, %v", written, err)
		}
	}
	for _, wire := range ctx.writer.wire {
		got := trackTestDecode(t, wire)
		if got.SSRC != 123 || got.PayloadType != 120 || got.SequenceNumber != packet.SequenceNumber || got.Timestamp != packet.Timestamp || got.Marker != packet.Marker || !reflect.DeepEqual(got.CSRC, packet.CSRC) || !bytes.Equal(got.Payload, packet.Payload) {
			t.Fatalf("RTP was not preserved: %+v", got)
		}
		if got.ExtensionProfile != rtp.ExtensionProfileTwoByte || !bytes.Equal(got.GetExtension(2), []byte{0xa1}) || !bytes.Equal(got.GetExtension(1), dd) {
			t.Fatalf("incorrect extension remap: %+v", got.Header)
		}
		for id := uint8(3); id <= 7; id++ {
			if got.GetExtension(id) != nil {
				t.Fatalf("forwarded hop-local extension %d", id)
			}
		}
		if !got.Padding || got.Header.PaddingSize != 7 || wire[len(wire)-1] != 7 {
			t.Fatalf("padding was not preserved: %+v", got.Header)
		}
	}
	after, err := packet.Marshal()
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("write modified incoming packet: %v", err)
	}
}

func TestLocalTrackExtensionProfilesAndMissingNegotiation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		uri     string
		out     int
		payload []byte
		profile uint16
	}{
		{"short audio", audioLevelURI, 2, []byte{1}, rtp.ExtensionProfileOneByte},
		{"high ID", audioLevelURI, 20, []byte{1}, rtp.ExtensionProfileTwoByte},
		{"long descriptor", dependencyDescriptorURI, 2, bytes.Repeat([]byte{1}, 32), rtp.ExtensionProfileTwoByte},
		{"empty descriptor", dependencyDescriptorURI, 2, []byte{}, rtp.ExtensionProfileTwoByte},
	} {
		t.Run(tc.name, func(t *testing.T) {
			track := trackTestNew(t, &livekit.TrackInfo{}, []webrtc.RTPHeaderExtensionParameter{{URI: tc.uri, ID: 1}}, newFeedbackRouter(), func() {}, func() {})
			ctx := trackTestBinding("publisher", 101, webrtc.RTPHeaderExtensionParameter{URI: tc.uri, ID: tc.out})
			trackTestBind(t, track, ctx)
			packet := trackTestPacket()
			packet.Extension, packet.ExtensionProfile = true, rtp.ExtensionProfileTwoByte
			if err := packet.SetExtension(1, tc.payload); err != nil {
				t.Fatal(err)
			}
			if written, err := track.write(packet); err != nil || !written {
				t.Fatalf("write = %v, %v", written, err)
			}
			got := trackTestDecode(t, ctx.writer.wire[0])
			if got.ExtensionProfile != tc.profile || !bytes.Equal(got.GetExtension(uint8(tc.out)), tc.payload) {
				t.Fatalf("extension profile/payload = %x/%x", got.ExtensionProfile, got.GetExtension(uint8(tc.out)))
			}
		})
	}
	for _, tc := range []struct{ uri, name string }{{audioLevelURI, "audio level"}, {dependencyDescriptorURI, "dependency descriptor"}} {
		t.Run("missing "+tc.name, func(t *testing.T) {
			track := trackTestNew(t, &livekit.TrackInfo{}, []webrtc.RTPHeaderExtensionParameter{{URI: tc.uri, ID: 1}}, newFeedbackRouter(), func() {}, func() {})
			ctx := trackTestBinding("publisher", 101)
			trackTestBind(t, track, ctx)
			// Negotiation is required only if this packet actually contains it.
			if written, err := track.write(trackTestPacket()); err != nil || !written {
				t.Fatalf("extension-free write = %v, %v", written, err)
			}
			packet := trackTestPacket()
			if err := packet.SetExtension(1, []byte{1}); err != nil {
				t.Fatal(err)
			}
			written, err := track.write(packet)
			if written || err == nil || !strings.Contains(err.Error(), tc.name) {
				t.Fatalf("missing required extension = %v, %v", written, err)
			}
			if len(ctx.writer.wire) != 1 {
				t.Fatal("invalid packet reached destination")
			}
		})
	}
}

func TestLocalTrackWriteReadinessAndSafeFailure(t *testing.T) {
	track := trackTestNew(t, &livekit.TrackInfo{}, nil, newFeedbackRouter(), func() {}, func() {})
	packet := trackTestPacket()
	if written, err := track.write(packet); written || err != nil {
		t.Fatalf("unbound write = %v, %v", written, err)
	}
	ctx := trackTestBinding("publisher", 101)
	trackTestBind(t, track, ctx)
	ctx.writer.zero = true
	if written, err := track.write(packet); written || err != nil {
		t.Fatalf("zero write = %v, %v", written, err)
	}
	ctx.writer.zero = false
	padding := &rtp.Packet{Header: rtp.Header{Version: 2, Padding: true, PaddingSize: 20}}
	if written, err := track.write(padding); written || err != nil {
		t.Fatalf("padding readiness = %v, %v", written, err)
	}
	got := trackTestDecode(t, ctx.writer.wire[0])
	if len(ctx.writer.wire[0]) != 32 || got.Header.PaddingSize != 20 || len(got.Payload) != 0 {
		t.Fatalf("padding packet = %+v", got)
	}
	if written, err := track.write(packet); !written || err != nil {
		t.Fatalf("payload readiness = %v, %v", written, err)
	}
	ctx.writer.err = errors.New("secret SDK transport detail")
	if written, err := track.write(packet); written || err != errTrackWrite {
		t.Fatalf("failed write = %v, %v", written, err)
	}
	track.stop()
	if written, err := track.write(packet); written || err != nil {
		t.Fatalf("stopped write = %v, %v", written, err)
	}
}

func TestLocalTrackStaleUnbindAndCancelledBind(t *testing.T) {
	router := newFeedbackRouter()
	plis, wakes := 0, 0
	track := trackTestNew(t, &livekit.TrackInfo{}, nil, router, func() { plis++ }, func() { wakes++ })
	old := trackTestBinding("old", 101)
	current := trackTestBinding("current", 202)
	trackTestBind(t, track, old)
	trackTestBind(t, track, current)
	if err := track.Unbind(old); err != nil {
		t.Fatal(err)
	}
	if !track.bound.Load() || track.lost.Load() {
		t.Fatal("stale Unbind removed current binding")
	}
	if written, err := track.write(trackTestPacket()); !written || err != nil {
		t.Fatalf("replacement write = %v, %v", written, err)
	}
	if len(old.writer.wire) != 0 || len(current.writer.wire) != 1 {
		t.Fatal("RTP reached obsolete binding")
	}
	// Reuse a sender ID but change its SSRC, as can happen on renegotiation.
	next := trackTestBinding("current", 303)
	trackTestBind(t, track, next)
	if err := track.Unbind(current); err != nil {
		t.Fatal(err)
	}
	if !track.bound.Load() || track.lost.Load() {
		t.Fatal("old sender SSRC removed replacement")
	}
	router.request(202, "current")
	if plis != 3 {
		t.Fatalf("obsolete binding requested PLI: %d", plis)
	}
	track.stop()
	if track.bound.Load() || track.lost.Load() {
		t.Fatal("intentional stop reported track loss")
	}
	late := trackTestBinding("late-publish", 404)
	trackTestBind(t, track, late)
	router.request(404, "late-publish")
	if written, err := track.write(trackTestPacket()); written || err != nil {
		t.Fatalf("late Bind write = %v, %v", written, err)
	}
	if track.bound.Load() || plis != 3 || len(late.writer.wire) != 0 {
		t.Fatal("late Publish reactivated stopped track")
	}
	if err := track.Close(); err != nil {
		t.Fatal(err)
	}
	if track.lost.Load() {
		t.Fatal("cleanup Close reported track loss")
	}
	if wakes != 3 {
		t.Fatalf("binding wake count = %d", wakes)
	}
}

func TestLocalTrackUnexpectedLossWakesLoop(t *testing.T) {
	for _, operation := range []string{"bind", "unbind", "close"} {
		t.Run(operation, func(t *testing.T) {
			wakes := 0
			track := trackTestNew(t, &livekit.TrackInfo{}, nil, newFeedbackRouter(), func() {}, func() { wakes++ })
			ctx := trackTestBinding("publisher", 101)
			trackTestBind(t, track, ctx)
			switch operation {
			case "bind":
				bad := trackTestBinding("unsupported", 202)
				bad.codecs = []webrtc.RTPCodecParameters{{RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2}}}
				if _, err := track.Bind(bad); err != errTrackBind {
					t.Fatalf("unsupported Bind = %v", err)
				}
			case "unbind":
				if err := track.Unbind(ctx); err != nil {
					t.Fatal(err)
				}
			case "close":
				if err := track.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if !track.lost.Load() || track.bound.Load() || wakes != 2 {
				t.Fatalf("loss not reported: lost=%v bound=%v wakes=%d", track.lost.Load(), track.bound.Load(), wakes)
			}
			if written, err := track.write(trackTestPacket()); written || err != nil {
				t.Fatalf("lost binding write = %v, %v", written, err)
			}
		})
	}
}

func TestTrackPublicationMetadataSurvivesTwoHops(t *testing.T) {
	for _, source := range []livekit.TrackSource{livekit.TrackSource_CAMERA, livekit.TrackSource_MICROPHONE, livekit.TrackSource_SCREEN_SHARE, livekit.TrackSource_SCREEN_SHARE_AUDIO} {
		for _, stream := range []string{"", "Alice/", "slides", "Alice/slides"} {
			info := &livekit.TrackInfo{Source: source, Stream: stream, Width: 1920, Height: 1080, Stereo: true, DisableDtx: true, Encryption: livekit.Encryption_GCM, BackupCodecPolicy: livekit.BackupCodecPolicy_SIMULCAST}
			first := publicationOptions("Alice", info)
			secondInfo := proto.Clone(info).(*livekit.TrackInfo)
			secondInfo.Stream = first.Stream
			second := publicationOptions("Alice", secondInfo)
			wantStream := "Alice/slides"
			if stream == "" || stream == "Alice/" {
				wantStream = "Alice/camera"
				if source == livekit.TrackSource_SCREEN_SHARE || source == livekit.TrackSource_SCREEN_SHARE_AUDIO {
					wantStream = "Alice/screen"
				}
			}
			if first.Name != "Alice" || first.Stream != wantStream || !reflect.DeepEqual(first, second) || first.Source != source || first.VideoWidth != 1920 || first.VideoHeight != 1080 || !first.Stereo || !first.DisableDTX || first.Encryption != info.Encryption || first.BackupCodecPolicy != info.BackupCodecPolicy {
				t.Fatalf("publication metadata changed for source %v stream %q: %+v -> %+v", source, stream, first, second)
			}
		}
	}
}

func TestLocalTrackConfigurePublicationClonesCodecLayers(t *testing.T) {
	info := &livekit.TrackInfo{
		Source: livekit.TrackSource_SCREEN_SHARE, Width: 1920, Height: 1080,
		Muted: true, Stereo: true, DisableDtx: true, DisableRed: true,
		Encryption: livekit.Encryption_CUSTOM, BackupCodecPolicy: livekit.BackupCodecPolicy_REGRESSION,
		AudioFeatures: []livekit.AudioTrackFeature{livekit.AudioTrackFeature_TF_STEREO, livekit.AudioTrackFeature_TF_NO_DTX},
		Layers:        []*livekit.VideoLayer{{Quality: livekit.VideoQuality_LOW, Width: 320, Height: 180, Ssrc: 1}},
		Codecs: []*livekit.SimulcastCodecInfo{
			{MimeType: webrtc.MimeTypeVP8, Layers: []*livekit.VideoLayer{{Width: 640}}},
			{MimeType: "VIDEO/VP9", VideoLayerMode: livekit.VideoLayer_MULTIPLE_SPATIAL_LAYERS_PER_STREAM, Layers: []*livekit.VideoLayer{nil, {Quality: livekit.VideoQuality_HIGH, Width: 1920, Height: 1080, Ssrc: 77, RepairSsrc: 88, Rid: "upstream"}}},
		},
	}
	before := proto.Clone(info)
	track := trackTestNew(t, info, nil, newFeedbackRouter(), func() {}, func() {})
	req := &livekit.AddTrackRequest{Name: "Alice", Stream: "Alice/screen", Layers: []*livekit.VideoLayer{{Width: 1}}}
	track.ConfigurePublication(req)
	if req.Source != info.Source || req.Width != 1920 || req.Height != 1080 || !req.Muted || !req.Stereo || !req.DisableDtx || !req.DisableRed || req.Encryption != info.Encryption || req.BackupCodecPolicy != info.BackupCodecPolicy || !reflect.DeepEqual(req.AudioFeatures, info.AudioFeatures) || req.Name != "Alice" || req.Stream != "Alice/screen" {
		t.Fatalf("metadata was not preserved: %v", req)
	}
	if len(req.Layers) != 1 || req.Layers[0].Width != 1920 || req.Layers[0].Height != 1080 || req.Layers[0].Quality != livekit.VideoQuality_HIGH || req.Layers[0].Ssrc != 0 || req.Layers[0].RepairSsrc != 0 || req.Layers[0].Rid != "" {
		t.Fatalf("incorrect codec layers: %v", req.Layers)
	}
	if len(req.SimulcastCodecs) != 1 || req.SimulcastCodecs[0].Codec != webrtc.MimeTypeVP9 || req.SimulcastCodecs[0].Cid != track.ID() || req.SimulcastCodecs[0].VideoLayerMode != livekit.VideoLayer_MULTIPLE_SPATIAL_LAYERS_PER_STREAM || !reflect.DeepEqual(req.SimulcastCodecs[0].Layers, req.Layers) {
		t.Fatalf("incorrect simulcast metadata: %v", req.SimulcastCodecs)
	}
	req.Layers[0].Width = 12
	req.AudioFeatures[0] = livekit.AudioTrackFeature_TF_ECHO_CANCELLATION
	if !proto.Equal(before, info) {
		t.Fatal("publication hook modified source metadata")
	}
}

func TestLocalTrackConfigurePublicationPreservesEmptyLayerMode(t *testing.T) {
	for _, fallback := range []bool{false, true} {
		info := &livekit.TrackInfo{Codecs: []*livekit.SimulcastCodecInfo{{MimeType: webrtc.MimeTypeVP9, VideoLayerMode: livekit.VideoLayer_MULTIPLE_SPATIAL_LAYERS_PER_STREAM}}}
		if fallback {
			info.Layers = []*livekit.VideoLayer{{Width: 640, Height: 360, Ssrc: 12, RepairSsrc: 13, Rid: "source"}}
		}
		track := trackTestNew(t, info, nil, newFeedbackRouter(), func() {}, func() {})
		req := &livekit.AddTrackRequest{Layers: []*livekit.VideoLayer{{Width: 999}}}
		track.ConfigurePublication(req)
		if len(req.SimulcastCodecs) != 1 || req.SimulcastCodecs[0].VideoLayerMode != livekit.VideoLayer_MULTIPLE_SPATIAL_LAYERS_PER_STREAM {
			t.Fatalf("lost layer mode: %v", req)
		}
		if fallback {
			if len(req.Layers) != 1 || req.Layers[0].Width != 640 || req.Layers[0].Ssrc != 0 || req.Layers[0].RepairSsrc != 0 || req.Layers[0].Rid != "" {
				t.Fatalf("incorrect fallback layers: %v", req.Layers)
			}
		} else if len(req.Layers) != 0 || len(req.SimulcastCodecs[0].Layers) != 0 {
			t.Fatal("invented layers for empty source")
		}
	}
}

func trackTestInterceptor(t *testing.T, router *feedbackRouter) interceptor.Interceptor {
	t.Helper()
	i, err := router.NewInterceptor("")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = i.Close() })
	return i
}

func trackTestLocalStream(i interceptor.Interceptor, ctx *trackTestContext) {
	i.BindLocalStream(&interceptor.StreamInfo{ID: ctx.id, SSRC: uint32(ctx.ssrc)}, interceptor.RTPWriterFunc(func(*rtp.Header, []byte, interceptor.Attributes) (int, error) { return 0, nil }))
}

func trackTestFeedback(t *testing.T, i interceptor.Interceptor, packets ...rtcp.Packet) {
	t.Helper()
	wire, err := rtcp.Marshal(packets)
	if err != nil {
		t.Fatal(err)
	}
	attributes := interceptor.Attributes{"caller": "preserved"}
	reader := i.BindRTCPReader(interceptor.RTCPReaderFunc(func(buf []byte, a interceptor.Attributes) (int, interceptor.Attributes, error) {
		return copy(buf, wire), a, nil
	}))
	buffer := make([]byte, len(wire))
	n, gotAttributes, err := reader.Read(buffer, attributes)
	if err != nil || n != len(wire) || !bytes.Equal(wire, buffer) || !reflect.DeepEqual(gotAttributes, attributes) {
		t.Fatalf("RTCP observer changed read: %d, %v, %v", n, gotAttributes, err)
	}
}

func TestFeedbackRouterPLIAndMultipleFIRTargets(t *testing.T) {
	router := newFeedbackRouter()
	i := trackTestInterceptor(t, router)
	calls := [2]int{}
	contexts := []*trackTestContext{trackTestBinding("first", 101), trackTestBinding("second", 202)}
	for index, ctx := range contexts {
		track := trackTestNew(t, &livekit.TrackInfo{}, nil, router, func() { calls[index]++ }, func() {})
		trackTestBind(t, track, ctx)
		trackTestLocalStream(i, ctx)
	}
	trackTestFeedback(t, i,
		&rtcp.PictureLossIndication{MediaSSRC: 101},
		&rtcp.FullIntraRequest{FIR: []rtcp.FIREntry{{SSRC: 101}, {SSRC: 202}, {SSRC: 999}}},
		&rtcp.TransportLayerNack{MediaSSRC: 202, Nacks: []rtcp.NackPair{{PacketID: 1}}},
	)
	if calls != [2]int{3, 2} {
		t.Fatalf("PLI/FIR routes = %v", calls)
	}
}

func TestFeedbackRouterSeparatesPublisherAndSubscriberAndRooms(t *testing.T) {
	left, right := newFeedbackRouter(), newFeedbackRouter()
	publisher := trackTestInterceptor(t, left)
	subscriber := trackTestInterceptor(t, left)
	otherPublisher := trackTestInterceptor(t, right)
	calls := [2]int{}
	ctx := trackTestBinding("same-id", 101)
	for index, router := range []*feedbackRouter{left, right} {
		track := trackTestNew(t, &livekit.TrackInfo{}, nil, router, func() { calls[index]++ }, func() {})
		trackTestBind(t, track, ctx)
	}
	trackTestLocalStream(publisher, ctx)
	trackTestLocalStream(otherPublisher, ctx)
	// The subscriber may receive the exact same numerical SSRC as an outgoing
	// publisher stream. Receiving it does not make it an outgoing route.
	subscriber.BindRemoteStream(&interceptor.StreamInfo{ID: ctx.id, SSRC: 101}, interceptor.RTPReaderFunc(func([]byte, interceptor.Attributes) (int, interceptor.Attributes, error) { return 0, nil, io.EOF }))
	trackTestFeedback(t, subscriber, &rtcp.PictureLossIndication{MediaSSRC: 101})
	if calls != [2]int{1, 1} {
		t.Fatalf("subscriber routed feedback: %v", calls)
	}
	trackTestFeedback(t, publisher, &rtcp.PictureLossIndication{MediaSSRC: 101})
	if calls != [2]int{2, 1} {
		t.Fatalf("publisher crossed Room boundary: %v", calls)
	}
	trackTestFeedback(t, otherPublisher, &rtcp.FullIntraRequest{FIR: []rtcp.FIREntry{{SSRC: 101}}})
	if calls != [2]int{2, 2} {
		t.Fatalf("other publisher crossed Room boundary: %v", calls)
	}
}

func TestFeedbackRouterStaleOwnerAndBindingCannotRemoveReplacement(t *testing.T) {
	router := newFeedbackRouter()
	i := trackTestInterceptor(t, router)
	oldCalls, newCalls := 0, 0
	old := trackTestNew(t, &livekit.TrackInfo{}, nil, router, func() { oldCalls++ }, func() {})
	replacement := trackTestNew(t, &livekit.TrackInfo{}, nil, router, func() { newCalls++ }, func() {})
	oldCtx, newCtx := trackTestBinding("old", 101), trackTestBinding("new", 101)
	trackTestBind(t, old, oldCtx)
	trackTestLocalStream(i, oldCtx)
	trackTestBind(t, replacement, newCtx)
	trackTestLocalStream(i, newCtx)
	old.stop()
	if err := old.Unbind(oldCtx); err != nil {
		t.Fatal(err)
	}
	i.UnbindLocalStream(&interceptor.StreamInfo{ID: "old", SSRC: 101})
	trackTestFeedback(t, i, &rtcp.PictureLossIndication{MediaSSRC: 101})
	if oldCalls != 1 || newCalls != 2 {
		t.Fatalf("stale owner removed replacement: %d, %d", oldCalls, newCalls)
	}
	nextCtx := trackTestBinding("next", 101)
	trackTestBind(t, replacement, nextCtx)
	trackTestLocalStream(i, nextCtx)
	if err := replacement.Unbind(newCtx); err != nil {
		t.Fatal(err)
	}
	i.UnbindLocalStream(&interceptor.StreamInfo{ID: "new", SSRC: 101})
	trackTestFeedback(t, i, &rtcp.PictureLossIndication{MediaSSRC: 101})
	if oldCalls != 1 || newCalls != 4 || replacement.lost.Load() || !replacement.bound.Load() {
		t.Fatalf("stale binding removed replacement: %d, %d", oldCalls, newCalls)
	}
	replacement.stop()
	trackTestFeedback(t, i, &rtcp.PictureLossIndication{MediaSSRC: 101})
	if newCalls != 4 {
		t.Fatal("stopped binding requested keyframe")
	}
}

func TestFeedbackObserverPassesReadErrorsWithoutRouting(t *testing.T) {
	router := newFeedbackRouter()
	i := trackTestInterceptor(t, router)
	calls := 0
	ctx := trackTestBinding("publisher", 101)
	track := trackTestNew(t, &livekit.TrackInfo{}, nil, router, func() { calls++ }, func() {})
	trackTestBind(t, track, ctx)
	trackTestLocalStream(i, ctx)
	wire, err := rtcp.Marshal([]rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: 101}})
	if err != nil {
		t.Fatal(err)
	}
	reader := i.BindRTCPReader(interceptor.RTCPReaderFunc(func(buf []byte, a interceptor.Attributes) (int, interceptor.Attributes, error) {
		return copy(buf, wire), a, io.ErrUnexpectedEOF
	}))
	buffer := make([]byte, len(wire))
	n, _, err := reader.Read(buffer, nil)
	if n != len(wire) || err != io.ErrUnexpectedEOF || calls != 1 {
		t.Fatalf("failed read was routed or changed: %d, %v, %d", n, err, calls)
	}
}
