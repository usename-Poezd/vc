//go:build integration

package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/livekit/server-sdk-go/v2/pkg/oggreader"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
	"github.com/pion/webrtc/v4/pkg/media/ivfreader"
	"github.com/pion/webrtc/v4/pkg/media/samplebuilder"
	"google.golang.org/protobuf/proto"
)

// This is an actual four-SFU tree, not four rooms on one SFU. The wire probes
// operate on SRTP headers only; they neither decrypt nor manufacture packets.
func TestBridgeE2ETreeMediaAndMetrics(t *testing.T) {
	h := newE2E(t)
	video, audio := treeMedia(t)
	s1, s2, s3, s4 := h.startSFU("mr1"), h.startSFU("mr2"), h.startSFU("mr3"), h.startSFU("mr4")
	b2, b3, b4 := h.startBridge("mr2", s2), h.startBridge("mr3", s3), h.startBridge("mr4", s4)
	meeting := "tree-media"

	// MR2 -> MR1 uses a loss-injecting UDP hop. MR4 -> MR2 is forced
	// through real TURN; its probe counts inner RTP and outer TURN separately.
	direct := newTreeUDP(t, s1.ICEPort, false)
	relay := newTreeUDP(t, s2.TurnPort, true)
	directURL := treeSignalProxy(t, h.proxyCertificate, s1, direct, false)
	relayURL := treeSignalProxy(t, h.proxyCertificate, s2, relay, true)
	r21 := b2.request(t, s1, meeting, "internal")
	r21.RemoteUrl = directURL
	r32 := b3.request(t, s2, meeting, "internal")
	r42 := b4.request(t, s2, meeting, "external")
	r42.RemoteUrl = relayURL
	b2.start(t, r21)
	b3.start(t, r32)
	b4.start(t, r42)
	// Stop the owning processes before tearing down signaling and UDP proxies.
	t.Cleanup(func() {
		for _, b := range []*e2eBridge{b4, b3, b2} {
			b.terminate(t)
		}
	})

	aliceMedia, bobMedia, carolMedia := newTreeCapture(t), newTreeCapture(t), newTreeCapture(t)
	alice := h.joinWith(s3, meeting, "Alice", true, aliceMedia.callbacks(t))
	bob := h.joinWith(s1, meeting, "Bob", true, bobMedia.callbacks(t))
	carol := h.joinWith(s4, meeting, "Carol", true, carolMedia.callbacks(t))
	for _, c := range []*e2eClient{alice, bob, carol} {
		c.awaitEvent(t, func(e e2eEvent) bool { return slices.Contains(e.Users, "Alice") })
	}

	// ServeBridge detaches its DC from the ordinary LiveKit data path.
	// Observe the SFU delta separately; no control frame may be billed as RTP.
	quiet := []string{b2.metrics(t), b3.metrics(t), b4.metrics(t)}
	sfuQuiet := treeMetric(t, s1.metrics(t), "vc_bridge_bytes_total", "incoming", "internal")
	alice.setHand(t, true)
	treeOneHand(t, bob, "Alice", true)
	treeOneHand(t, carol, "Alice", true)
	for i, b := range []*e2eBridge{b2, b3, b4} {
		treeSameRTP(t, quiet[i], b.metrics(t))
	}
	t.Logf("control-only: SFU incoming delta %d, Bridge RTP delta 0",
		treeMetric(t, s1.metrics(t), "vc_bridge_bytes_total", "incoming", "internal")-sfuQuiet)

	before2, before4 := b2.metrics(t), b4.metrics(t)
	wireBefore2, wireBefore4 := direct.snapshot(), relay.snapshot()
	sfuBefore1, sfuBefore2 := s1.metrics(t), s2.metrics(t)
	aliceVideo := treePublish(t, h.ctx, alice.Room, "Alice", livekit.TrackSource_CAMERA, video, 100*time.Millisecond)
	aliceAudio := treePublish(t, h.ctx, alice.Room, "Alice", livekit.TrackSource_MICROPHONE, audio, 20*time.Millisecond)
	bobScreen := treePublish(t, h.ctx, bob.Room, "Bob", livekit.TrackSource_SCREEN_SHARE, video, 100*time.Millisecond)
	carolVideo := treePublish(t, h.ctx, carol.Room, "Carol", livekit.TrackSource_CAMERA, video, 100*time.Millisecond)
	pumps := []*treePump{aliceVideo, aliceAudio, bobScreen, carolVideo}

	waitE2E(t, 15*time.Second, "two-hop Alice video and reverse screen", func() bool {
		return bobMedia.frameCount("Alice", livekit.TrackSource_CAMERA) >= 3 &&
			aliceMedia.frameCount("Bob", livekit.TrackSource_SCREEN_SHARE) >= 3 &&
			bobMedia.frameCount("Carol", livekit.TrackSource_CAMERA) >= 3 &&
			carolMedia.frameCount("Alice", livekit.TrackSource_CAMERA) >= 3
	})
	treeDecodeVP9(t, "two-hop-Alice", bobMedia.frames("Alice", livekit.TrackSource_CAMERA))
	treeDecodeVP9(t, "reverse-screen", aliceMedia.frames("Bob", livekit.TrackSource_SCREEN_SHARE))
	treeDecodeVP9(t, "branch-Carol", bobMedia.frames("Carol", livekit.TrackSource_CAMERA))
	treeSinglePublication(t, bob.Room, "Alice", livekit.TrackSource_CAMERA)
	treeSinglePublication(t, alice.Room, "Bob", livekit.TrackSource_SCREEN_SHARE)
	waitE2E(t, 10*time.Second, "remote Opus in Bob's personal slots", func() bool {
		return bobMedia.hasSlot("Alice") && bobMedia.hasAudio(audio)
	})
	// With only Alice's microphone published, any non-empty Opus payload
	// returned to her audio slots would be her own microphone looped back.
	if aliceMedia.hasSlot("Alice") || aliceMedia.audioPackets.Load() != 0 {
		t.Fatal("Alice's microphone returned in her own audio.slots")
	}

	// Arm only after healthy forwarding, so startup loss cannot satisfy this.
	// A real dropped SRTP packet must provoke a retransmission on this same hop.
	lossAlice := bobMedia.frameCount("Alice", livekit.TrackSource_CAMERA)
	lossCarol := bobMedia.frameCount("Carol", livekit.TrackSource_CAMERA)
	direct.armLoss(t)
	waitE2E(t, 10*time.Second, "NACK retransmission from Bridge to MR1", func() bool {
		return direct.snapshot().Recovered &&
			bobMedia.frameCount("Alice", livekit.TrackSource_CAMERA) > lossAlice+2 &&
			bobMedia.frameCount("Carol", livekit.TrackSource_CAMERA) > lossCarol+2
	})
	for _, p := range pumps {
		p.pause(t)
	}
	treeWireQuiet(t, direct, relay)
	wireAfter2, wireAfter4 := direct.snapshot(), relay.snapshot()
	after2, after4 := b2.metrics(t), b4.metrics(t)
	treeWireAccounting(t, "internal/direct", before2, after2, "internal", wireBefore2, wireAfter2)
	treeWireAccounting(t, "external/TURN", before4, after4, "external", wireBefore4, wireAfter4)
	if wireAfter4.TURNDataPackets == wireBefore4.TURNDataPackets || wireAfter4.OuterBytes-wireBefore4.OuterBytes <= wireAfter4.InnerBytes-wireBefore4.InnerBytes {
		t.Fatal("forced TURN did not carry encapsulated media with additional wire overhead")
	}
	// All primary and retransmitted RTP are counted at the remote transport,
	// once, not once per TURN leg. The DTLS-negotiated SRTP tag is removed by
	// the probe, so the exact comparison rejects missing or double-counted retries.
	if wireAfter2.Retransmissions == wireBefore2.Retransmissions {
		t.Fatal("no actual retransmission crossed the measured Bridge hop")
	}

	for _, p := range pumps {
		p.resume(t)
	}
	leftAlice := bobMedia.frameCount("Alice", livekit.TrackSource_CAMERA)
	leftScreen := aliceMedia.frameCount("Bob", livekit.TrackSource_SCREEN_SHARE)
	b4.stop(t, r42.Ref)
	bob.awaitEvent(t, func(e e2eEvent) bool { return e.Kind == "participants_left" && slices.Contains(e.Users, "Carol") })
	waitE2E(t, 10*time.Second, "only the detached branch's publications disappear", func() bool {
		return treePublicationCount(bob.Room, "Carol", livekit.TrackSource_CAMERA) == 0 &&
			treePublicationCount(bob.Room, "Alice", livekit.TrackSource_CAMERA) == 1 &&
			bobMedia.frameCount("Alice", livekit.TrackSource_CAMERA) > leftAlice+2 &&
			aliceMedia.frameCount("Bob", livekit.TrackSource_SCREEN_SHARE) > leftScreen+2
	})
	if len(b4.inspect(t, meeting).Links) != 0 || len(b2.inspect(t, meeting).Links) != 1 || len(b3.inspect(t, meeting).Links) != 1 {
		t.Fatal("stopping MR4 changed the surviving tree links")
	}
	observer := h.join(s1, meeting, "Observer", false)
	observer.awaitEvent(t, func(e e2eEvent) bool {
		return e.Kind == "snapshot" && slices.Contains(e.Users, "Alice") &&
			slices.Contains(e.Users, "Bob") && !slices.Contains(e.Users, "Carol")
	})
	alice.setHand(t, false)
	treeOneHand(t, bob, "Alice", false)

	for _, p := range pumps {
		p.pause(t)
	}
	beforeStop3 := b3.metrics(t)
	b3.stop(t, r32.Ref)
	b2.stop(t, r21.Ref)
	// Stopping flushes SFU per-participant reports. Its counters also include
	// signaling and room-control data, so compare direction and lower bounds,
	// deliberately not equality between different accounting layers.
	waitE2E(t, 15*time.Second, "SFU incoming/outgoing internal RTP lower bounds", func() bool {
		return treeSFUBounds(t, sfuBefore1, s1.metrics(t), before2, after2, "internal", wireAfter2.DroppedBytes)
	})
	waitE2E(t, 15*time.Second, "SFU incoming/outgoing external RTP lower bounds", func() bool {
		return treeSFUBounds(t, sfuBefore2, s2.metrics(t), before4, after4, "external", 0)
	})
	for i, b := range []*e2eBridge{b2, b3, b4} {
		// A Stop must not reset counters accumulated by its former Room.
		old, final := []string{after2, beforeStop3, after4}[i], b.metrics(t)
		for _, network := range []string{"internal", "external"} {
			for _, direction := range []string{"incoming", "outgoing"} {
				treeDelta(t, old, final, "bridge_upstream_bytes_total", direction, network)
			}
		}
	}
	direct.requireHealthy(t)
	relay.requireHealthy(t)
}

func TestBridgeE2EInitialMedia(t *testing.T) {
	h := newE2E(t)
	video, _ := treeMedia(t)
	local, remote := h.startSFU("initial-local"), h.startSFU("initial-remote")
	b := h.startBridge(local.ID, local)
	const meeting = "initial-media"
	alice := h.join(local, meeting, "Alice", true)
	capture := newTreeCapture(t)
	bob := h.joinWith(remote, meeting, "Bob", true, capture.callbacks(t))
	alice.awaitEvent(t, func(e e2eEvent) bool { return e.Kind == "snapshot" })
	// More sources than the per-direction startup window, all advertised
	// before Bridge joins. A muted screen must not block their readiness.
	for range 11 {
		treePublish(t, h.ctx, alice.Room, "untrusted", livekit.TrackSource_CAMERA, video, 200*time.Millisecond)
	}
	screen := treePublish(t, h.ctx, alice.Room, "Alice", livekit.TrackSource_SCREEN_SHARE, video, 200*time.Millisecond)
	screen.publication.SetMuted(true)
	waitE2E(t, 8*time.Second, "initial SFU publications", func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		p, err := local.roomService().GetParticipant(ctx, &livekit.RoomParticipantIdentity{Room: meeting, Identity: "Alice"})
		if err != nil || len(p.Tracks) != 12 {
			return false
		}
		return slices.ContainsFunc(p.Tracks, func(info *livekit.TrackInfo) bool {
			return info.Source == livekit.TrackSource_SCREEN_SHARE && info.Muted
		})
	})
	req := b.request(t, remote, meeting, "external")
	b.start(t, req)
	waitE2E(t, 8*time.Second, "eleven cameras by the original author", func() bool {
		return treePublicationCount(bob.Room, "Alice", livekit.TrackSource_CAMERA) == 11 &&
			capture.frameCount("Alice", livekit.TrackSource_CAMERA) > 0
	})
	for _, muted := range []bool{false, true, false} {
		n := capture.frameCount("Alice", livekit.TrackSource_SCREEN_SHARE)
		screen.publication.SetMuted(muted)
		waitE2E(t, 8*time.Second, fmt.Sprintf("screen mute=%t", muted), func() bool {
			for _, p := range bob.Room.GetRemoteParticipants() {
				pub := p.GetTrackPublication(livekit.TrackSource_SCREEN_SHARE)
				if pub != nil && pub.IsMuted() == muted && (muted || capture.frameCount("Alice", livekit.TrackSource_SCREEN_SHARE) > n) {
					return true
				}
			}
			return false
		})
	}
	screen.pause(t)
	if err := alice.Room.LocalParticipant.UnpublishTrack(screen.publication.SID()); err != nil {
		t.Fatal(err)
	}
	waitE2E(t, 5*time.Second, "screen unpublish", func() bool {
		return treePublicationCount(bob.Room, "Alice", livekit.TrackSource_SCREEN_SHARE) == 0
	})
	n := capture.frameCount("Alice", livekit.TrackSource_CAMERA)
	waitE2E(t, 5*time.Second, "cameras after screen unpublish", func() bool {
		return capture.frameCount("Alice", livekit.TrackSource_CAMERA) > n
	})
	b.stop(t, req.Ref)
}

func treeOneHand(t *testing.T, c *e2eClient, user string, raised bool) {
	t.Helper()
	c.awaitEvent(t, func(e e2eEvent) bool { return e.Kind == "hand_changed" && e.UserID == user && e.Raised == raised })
	timer := time.NewTimer(750 * time.Millisecond)
	defer timer.Stop()
	for {
		select {
		case e := <-c.Events:
			if e.Kind == "hand_changed" && e.UserID == user && e.Raised == raised {
				t.Fatalf("duplicate HandChanged for %s", user)
			}
		case <-timer.C:
			return
		}
	}
}

func treeMedia(t *testing.T) ([][]byte, [][]byte) {
	t.Helper()
	work := t.TempDir()
	ivf, ogg := filepath.Join(work, "source.ivf"), filepath.Join(work, "source.ogg")
	treeFFmpeg(t, "-f", "lavfi", "-i", "testsrc2=size=160x96:rate=10", "-frames:v", "12", "-c:v", "libvpx-vp9", "-deadline", "realtime", "-cpu-used", "8", "-g", "1", "-f", "ivf", ivf)
	// This is a test tone, not music; Opus and its audio-level extension must
	// traverse both relays and the SFU's real personal-slot routing.
	treeFFmpeg(t, "-f", "lavfi", "-i", "sine=frequency=997:sample_rate=48000:duration=1", "-ac", "1", "-c:a", "libopus", "-application", "voip", "-frame_duration", "20", "-page_duration", "20000", "-f", "ogg", ogg)
	v, err := os.Open(ivf)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	vr, hdr, err := ivfreader.NewWith(v)
	if err != nil || hdr.FourCC != "VP90" {
		t.Fatalf("VP9 IVF header: %v", err)
	}
	var video [][]byte
	for {
		frame, _, err := vr.ParseNextFrame()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		video = append(video, frame)
	}
	a, err := os.Open(ogg)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	ar, _, err := oggreader.NewOggReader(a)
	if err != nil {
		t.Fatal(err)
	}
	var audio [][]byte
	for {
		packet, err := ar.ReadPacket()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if bytes.HasPrefix(packet, []byte("OpusTags")) {
			continue
		}
		audio = append(audio, packet)
	}
	if len(video) == 0 || len(audio) == 0 {
		t.Fatal("FFmpeg produced no encoded media")
	}
	return video, audio
}

func treeFFmpeg(t *testing.T, args ...string) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "ffmpeg", append([]string{"-hide_banner", "-loglevel", "error", "-nostdin", "-y", "-threads", "1"}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("FFmpeg: %v\n%s", err, out)
	}
	return out
}

func treeDecodeVP9(t *testing.T, name string, frames [][]byte) {
	t.Helper()
	var data bytes.Buffer
	header := make([]byte, 32)
	copy(header, "DKIF")
	binary.LittleEndian.PutUint16(header[6:], 32)
	copy(header[8:], "VP90")
	binary.LittleEndian.PutUint16(header[12:], 160)
	binary.LittleEndian.PutUint16(header[14:], 96)
	binary.LittleEndian.PutUint32(header[16:], 10)
	binary.LittleEndian.PutUint32(header[20:], 1)
	binary.LittleEndian.PutUint32(header[24:], uint32(len(frames)))
	data.Write(header)
	for i, f := range frames {
		var fh [12]byte
		binary.LittleEndian.PutUint32(fh[:4], uint32(len(f)))
		binary.LittleEndian.PutUint64(fh[4:], uint64(i))
		data.Write(fh[:])
		data.Write(f)
	}
	work := t.TempDir()
	path, raw := filepath.Join(work, name+".ivf"), filepath.Join(work, name+".yuv")
	if err := os.WriteFile(path, data.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	treeFFmpeg(t, "-xerror", "-i", path, "-frames:v", "3", "-pix_fmt", "yuv420p", "-f", "rawvideo", raw)
	info, err := os.Stat(raw)
	if err != nil || info.Size() < 160*96*3/2 {
		t.Fatalf("%s: no decoded VP9 frame: %v", name, err)
	}
}

type treePump struct {
	publication *lksdk.LocalTrackPublication
	commands    chan bool
	ack         chan struct{}
	done        chan struct{}
	errors      chan error
}

func treePublish(t *testing.T, ctx context.Context, room *lksdk.Room, author string, source livekit.TrackSource, samples [][]byte, duration time.Duration) *treePump {
	t.Helper()
	codec := webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP9, ClockRate: 90000}
	stream := author + "/camera"
	if source == livekit.TrackSource_MICROPHONE {
		codec = webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2}
	}
	if source == livekit.TrackSource_SCREEN_SHARE {
		stream = author + "/screen"
	}
	track, err := lksdk.NewLocalTrack(codec)
	if err != nil {
		t.Fatal(err)
	}
	publication, err := room.LocalParticipant.PublishTrack(track, &lksdk.TrackPublicationOptions{Name: author, Source: source, Stream: stream, VideoWidth: 160, VideoHeight: 96, DisableDTX: true})
	if err != nil {
		t.Fatalf("publish %s %s: %v", author, source, err)
	}
	p := &treePump{publication: publication, commands: make(chan bool), ack: make(chan struct{}), done: make(chan struct{}), errors: make(chan error, 1)}
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		defer close(p.done)
		ticker := time.NewTicker(duration)
		defer ticker.Stop()
		paused, i := false, 0
		level := uint8(10)
		for {
			select {
			case <-ctx.Done():
				return
			case paused = <-p.commands:
				p.ack <- struct{}{}
			case <-ticker.C:
				if paused {
					continue
				}
				opts := &lksdk.SampleWriteOptions{}
				if source == livekit.TrackSource_MICROPHONE {
					opts.AudioLevel = &level
				}
				if err := track.WriteSample(media.Sample{Data: samples[i%len(samples)], Duration: duration}, opts); err != nil {
					select {
					case p.errors <- err:
					default:
					}
					return
				}
				i++
			}
		}
	}()
	t.Cleanup(func() { cancel(); <-p.done; _ = track.Close() })
	return p
}

func (p *treePump) pause(t *testing.T)  { p.command(t, true) }
func (p *treePump) resume(t *testing.T) { p.command(t, false) }
func (p *treePump) command(t *testing.T, paused bool) {
	t.Helper()
	select {
	case p.commands <- paused:
	case err := <-p.errors:
		t.Fatalf("media writer: %v", err)
	case <-p.done:
		t.Fatal("media writer stopped")
	case <-time.After(3 * time.Second):
		t.Fatal("media writer did not acknowledge pause/resume")
	}
	select {
	case <-p.ack:
	case <-time.After(3 * time.Second):
		t.Fatal("media writer did not finish pause/resume")
	}
}

type treeCapture struct {
	mu           sync.Mutex
	wg           sync.WaitGroup
	video        map[string][][]byte
	counts       map[string]uint64
	slots        []string
	audio        [][]byte
	audioPackets atomic.Uint64
}

func newTreeCapture(t *testing.T) *treeCapture {
	t.Helper()
	c := &treeCapture{video: make(map[string][][]byte), counts: make(map[string]uint64)}
	// Registered before joinWith: the Room is disconnected before readers wait.
	t.Cleanup(func() {
		done := make(chan struct{})
		go func() { c.wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("RTP capture did not stop after Room shutdown")
		}
	})
	return c
}
func treeFrameKey(author string, source livekit.TrackSource) string {
	return author + "/" + source.String()
}
func (c *treeCapture) callbacks(t *testing.T) *lksdk.RoomCallback {
	t.Helper()
	cb := lksdk.NewRoomCallback()
	cb.OnDataPacket = func(packet lksdk.DataPacket, params lksdk.DataReceiveParams) {
		if params.Topic != "audio.slots" {
			return
		}
		user, ok := packet.(*lksdk.UserDataPacket)
		if !ok {
			return
		}
		var m struct {
			Sources []string `json:"sources"`
		}
		if json.Unmarshal(user.Payload, &m) != nil {
			return
		}
		c.mu.Lock()
		c.slots = m.Sources
		c.mu.Unlock()
	}
	cb.OnTrackSubscribed = func(track *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, participant *lksdk.RemoteParticipant) {
		author, source, slots := pub.Name(), pub.Source(), participant.Identity() == "audio:slots"
		if track.Kind() == webrtc.RTPCodecTypeAudio && !slots {
			return
		}
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			var builder *samplebuilder.SampleBuilder
			if track.Kind() == webrtc.RTPCodecTypeVideo {
				builder = samplebuilder.New(256, &codecs.VP9Packet{}, 90000)
			}
			for {
				packet, _, err := track.ReadRTP()
				if err != nil {
					return
				}
				if len(packet.Payload) == 0 {
					continue
				}
				if builder == nil {
					c.audioPackets.Add(1)
					c.mu.Lock()
					if len(c.audio) < 200 {
						c.audio = append(c.audio, bytes.Clone(packet.Payload))
					}
					c.mu.Unlock()
					continue
				}
				builder.Push(packet)
				for sample := builder.Pop(); sample != nil; sample = builder.Pop() {
					c.mu.Lock()
					key := treeFrameKey(author, source)
					c.counts[key]++
					if len(c.video[key]) < 12 {
						c.video[key] = append(c.video[key], sample.Data)
					}
					c.mu.Unlock()
				}
			}
		}()
	}
	return cb
}
func (c *treeCapture) frameCount(author string, source livekit.TrackSource) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counts[treeFrameKey(author, source)]
}
func (c *treeCapture) frames(author string, source livekit.TrackSource) [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.video[treeFrameKey(author, source)])
}
func (c *treeCapture) hasSlot(author string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Contains(c.slots, author)
}
func (c *treeCapture) hasAudio(samples [][]byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, got := range c.audio {
		for _, sample := range samples {
			if bytes.Equal(got, sample) {
				return true
			}
		}
	}
	return false
}
func treePublicationCount(room *lksdk.Room, author string, source livekit.TrackSource) int {
	n := 0
	for _, p := range room.GetRemoteParticipants() {
		for _, pub := range p.TrackPublications() {
			if pub.Name() == author && pub.Source() == source {
				n++
			}
		}
	}
	return n
}
func treeSinglePublication(t *testing.T, room *lksdk.Room, author string, source livekit.TrackSource) {
	t.Helper()
	if n := treePublicationCount(room, author, source); n != 1 {
		t.Fatalf("%s %s: got %d publications, want one", author, source, n)
	}
	for _, p := range room.GetRemoteParticipants() {
		for _, pub := range p.TrackPublications() {
			if pub.Name() == author && pub.Source() == source {
				want := author + "/camera"
				if source == livekit.TrackSource_SCREEN_SHARE {
					want = author + "/screen"
				}
				if pub.TrackInfo().Stream != want {
					t.Fatalf("two-hop stream=%q, want %q", pub.TrackInfo().Stream, want)
				}
			}
		}
	}
}

// Parse only the two counters this scenario compares. SFU series also carry
// node labels, so matching the whole line or relying on label order is wrong.
func treeMetric(t *testing.T, text, name, direction, network string) uint64 {
	t.Helper()
	var total uint64
	found := false
	for line := range strings.SplitSeq(text, "\n") {
		if !strings.HasPrefix(line, name+"{") {
			continue
		}
		end := strings.IndexByte(line, '}')
		if end < 0 {
			t.Fatalf("malformed %s metric", name)
		}
		labels := line[:end]
		if !strings.Contains(labels, `direction="`+direction+`"`) || !strings.Contains(labels, `network="`+network+`"`) {
			continue
		}
		fields := strings.Fields(line[end+1:])
		if len(fields) == 0 {
			t.Fatalf("missing %s value", name)
		}
		v, err := strconv.ParseFloat(fields[0], 64)
		if err != nil || v < 0 {
			t.Fatalf("invalid %s value %q", name, fields[0])
		}
		total += uint64(v)
		found = true
	}
	if !found {
		t.Fatalf("missing %s direction=%s network=%s", name, direction, network)
	}
	return total
}
func treeDelta(t *testing.T, before, after, name, direction, network string) uint64 {
	t.Helper()
	a, b := treeMetric(t, after, name, direction, network), treeMetric(t, before, name, direction, network)
	if a < b {
		t.Fatalf("%s counter reset", name)
	}
	return a - b
}
func treeSameRTP(t *testing.T, before, after string) {
	t.Helper()
	for _, network := range []string{"internal", "external"} {
		for _, direction := range []string{"incoming", "outgoing"} {
			if treeDelta(t, before, after, "bridge_upstream_bytes_total", direction, network) != 0 {
				t.Fatalf("non-RTP traffic changed Bridge %s/%s", direction, network)
			}
		}
	}
}
func treeSFUBounds(t *testing.T, sf0, sf1, br0, br1, network string, lost uint64) bool {
	t.Helper()
	return treeDelta(t, sf0, sf1, "vc_bridge_bytes_total", "incoming", network)+lost >= treeDelta(t, br0, br1, "bridge_upstream_bytes_total", "outgoing", network) &&
		treeDelta(t, sf0, sf1, "vc_bridge_bytes_total", "outgoing", network) >= treeDelta(t, br0, br1, "bridge_upstream_bytes_total", "incoming", network)
}

type treeWire struct {
	IncomingPackets, IncomingBytes, IncomingPlainBytes uint64
	OutgoingPackets, OutgoingBytes, OutgoingPlainBytes uint64
	TURNDataPackets, OuterBytes, InnerBytes            uint64
	Retransmissions, DroppedBytes                      uint64
	Recovered                                          bool
}

type treeUDP struct {
	conn               *net.UDPConn
	target             *net.UDPAddr
	turn               bool
	mu                 sync.Mutex
	peers              map[string]*net.UDPConn
	wire               treeWire
	videoPT, rtxPT     map[uint8]bool
	tags               map[string]int
	lossArmed, dropped bool
	droppedSSRC        uint32
	droppedSN          uint16
	errors             chan error
	wg                 sync.WaitGroup
	readDone           chan struct{}
}

func newTreeUDP(t *testing.T, port int, turn bool) *treeUDP {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	p := &treeUDP{conn: conn, target: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port}, turn: turn, peers: make(map[string]*net.UDPConn), videoPT: make(map[uint8]bool), rtxPT: make(map[uint8]bool), tags: make(map[string]int), errors: make(chan error, 1), readDone: make(chan struct{})}
	go func() {
		defer close(p.readDone)
		buf := make([]byte, 65536)
		for {
			n, from, err := conn.ReadFromUDP(buf)
			if err != nil {
				if !errors.Is(err, net.ErrClosed) {
					p.report(err)
				}
				return
			}
			key := from.String()
			p.mu.Lock()
			peer := p.peers[key]
			if peer == nil {
				peer, err = net.DialUDP("udp4", nil, p.target)
				if err == nil {
					p.peers[key] = peer
					p.wg.Add(1)
					go p.receive(peer, from)
				}
			}
			p.mu.Unlock()
			if err != nil {
				p.report(err)
				return
			}
			if !p.observe(buf[:n], true, key) {
				continue
			}
			if _, err = peer.Write(buf[:n]); err != nil {
				p.report(err)
				return
			}
		}
	}()
	t.Cleanup(func() {
		_ = conn.Close()
		<-p.readDone
		p.mu.Lock()
		for _, peer := range p.peers {
			_ = peer.Close()
		}
		p.mu.Unlock()
		p.wg.Wait()
	})
	return p
}

func (p *treeUDP) receive(peer *net.UDPConn, from *net.UDPAddr) {
	defer p.wg.Done()
	buf := make([]byte, 65536)
	for {
		n, err := peer.Read(buf)
		if err != nil {
			if !errors.Is(err, net.ErrClosed) {
				p.report(err)
			}
			return
		}
		p.observe(buf[:n], false, from.String())
		if _, err = p.conn.WriteToUDP(buf[:n], from); err != nil {
			if !errors.Is(err, net.ErrClosed) {
				p.report(err)
			}
			return
		}
	}
}
func (p *treeUDP) report(err error) {
	select {
	case p.errors <- err:
	default:
	}
}
func (p *treeUDP) requireHealthy(t *testing.T) {
	t.Helper()
	select {
	case err := <-p.errors:
		t.Fatal(err)
	default:
	}
}
func (p *treeUDP) snapshot() treeWire { p.mu.Lock(); defer p.mu.Unlock(); return p.wire }
func (p *treeUDP) armLoss(t *testing.T) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.videoPT) == 0 {
		t.Fatal("publisher SDP did not negotiate VP9")
	}
	p.lossArmed = true
}
func (p *treeUDP) observe(raw []byte, outgoing bool, flow string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	data := raw
	if p.turn {
		data = treeTURNData(raw)
		if data == nil {
			return true
		}
		p.wire.TURNDataPackets++
		p.wire.OuterBytes += uint64(len(raw))
		p.wire.InnerBytes += uint64(len(data))
	}
	tag, err := treeSRTPTag(data)
	if err != nil {
		p.report(err)
		return true
	}
	if tag != 0 {
		p.tags[flow] = tag
	}
	if !treeIsRTP(data) {
		return true
	}
	tag = p.tags[flow]
	if tag == 0 {
		p.report(fmt.Errorf("RTP arrived before its DTLS SRTP profile was observed"))
		return true
	}
	plain := uint64(len(data) - tag)
	if outgoing {
		p.wire.OutgoingPackets++
		p.wire.OutgoingBytes += uint64(len(data))
		p.wire.OutgoingPlainBytes += plain
	} else {
		p.wire.IncomingPackets++
		p.wire.IncomingBytes += uint64(len(data))
		p.wire.IncomingPlainBytes += plain
	}
	if !outgoing {
		return true
	}
	pt, sn, ssrc := data[1]&127, binary.BigEndian.Uint16(data[2:4]), binary.BigEndian.Uint32(data[8:12])
	if p.dropped && ((ssrc == p.droppedSSRC && sn == p.droppedSN) || p.rtxPT[pt]) {
		p.wire.Retransmissions++
		p.wire.Recovered = true
	}
	if p.lossArmed && !p.dropped && p.videoPT[pt] && data[0]&0x20 == 0 && len(data) > 48 {
		p.dropped, p.droppedSSRC, p.droppedSN = true, ssrc, sn
		p.wire.DroppedBytes = plain
		return false
	}
	return true
}
func treeIsRTP(raw []byte) bool {
	return len(raw) >= 12 && raw[0]>>6 == 2 && !(raw[1] >= 192 && raw[1] <= 223)
}

// ServerHello's public use_srtp extension identifies the authentication tag.
// No key material or protected content is inspected. Both supported profiles
// leave RTP headers visible, and neither uses an MKI in this Pion/SFU setup.
func treeSRTPTag(datagram []byte) (int, error) {
	for len(datagram) >= 13 {
		recordLength := int(binary.BigEndian.Uint16(datagram[11:13]))
		if 13+recordLength > len(datagram) {
			return 0, nil
		}
		record := datagram[13 : 13+recordLength]
		handshake := datagram[0] == 22
		datagram = datagram[13+recordLength:]
		if !handshake {
			continue
		}
		for len(record) >= 12 {
			length := int(record[9])<<16 | int(record[10])<<8 | int(record[11])
			if 12+length > len(record) {
				break
			}
			body := record[12 : 12+length]
			serverHello := record[0] == 2 && record[6] == 0 && record[7] == 0 && record[8] == 0
			record = record[12+length:]
			if !serverHello || len(body) < 38 {
				continue
			}
			pos := 35 + int(body[34]) + 3 // version/random, session ID, cipher, compression
			if pos+2 > len(body) {
				continue
			}
			end := pos + 2 + int(binary.BigEndian.Uint16(body[pos:pos+2]))
			pos += 2
			if end > len(body) {
				continue
			}
			for pos+4 <= end {
				kind, n := binary.BigEndian.Uint16(body[pos:]), int(binary.BigEndian.Uint16(body[pos+2:]))
				pos += 4
				if pos+n > end {
					break
				}
				if kind == 14 && n >= 5 {
					extension := body[pos : pos+n]
					if binary.BigEndian.Uint16(extension[:2]) != 2 || extension[4] != 0 {
						return 0, fmt.Errorf("unexpected DTLS SRTP profile list or MKI")
					}
					switch binary.BigEndian.Uint16(extension[2:4]) {
					case 0x0001:
						return 10, nil // SRTP_AES128_CM_HMAC_SHA1_80
					case 0x0007:
						return 16, nil // SRTP_AEAD_AES_128_GCM
					default:
						return 0, fmt.Errorf("unsupported DTLS SRTP profile")
					}
				}
				pos += n
			}
		}
	}
	return 0, nil
}

func treeTURNData(raw []byte) []byte {
	if len(raw) < 4 {
		return nil
	}
	if raw[0]&0xc0 == 0x40 {
		n := int(binary.BigEndian.Uint16(raw[2:4]))
		if 4+n <= len(raw) {
			return raw[4 : 4+n]
		}
		return nil
	}
	if len(raw) < 20 || binary.BigEndian.Uint32(raw[4:8]) != 0x2112a442 {
		return nil
	}
	end := min(len(raw), 20+int(binary.BigEndian.Uint16(raw[2:4])))
	for pos := 20; pos+4 <= end; {
		kind, n := binary.BigEndian.Uint16(raw[pos:]), int(binary.BigEndian.Uint16(raw[pos+2:]))
		if pos+4+n > end {
			return nil
		}
		if kind == 0x0013 {
			return raw[pos+4 : pos+4+n]
		}
		pos += 4 + ((n + 3) &^ 3)
	}
	return nil
}
func treeWireQuiet(t *testing.T, probes ...*treeUDP) {
	t.Helper()
	previous := make([]treeWire, len(probes))
	stable := time.Now()
	waitE2E(t, 5*time.Second, "drain RTP and retransmissions", func() bool {
		changed := false
		for i, p := range probes {
			p.requireHealthy(t)
			now := p.snapshot()
			if now != previous[i] {
				changed = true
				previous[i] = now
			}
		}
		if changed {
			stable = time.Now()
		}
		return time.Since(stable) >= 350*time.Millisecond
	})
}
func treeWireAccounting(t *testing.T, label, before, after, network string, w0, w1 treeWire) {
	t.Helper()
	for _, v := range []struct {
		direction      string
		packets, bytes uint64
	}{
		{"incoming", w1.IncomingPackets - w0.IncomingPackets, w1.IncomingPlainBytes - w0.IncomingPlainBytes},
		{"outgoing", w1.OutgoingPackets - w0.OutgoingPackets, w1.OutgoingPlainBytes - w0.OutgoingPlainBytes},
	} {
		got := treeDelta(t, before, after, "bridge_upstream_bytes_total", v.direction, network)
		if v.packets == 0 || got != v.bytes {
			t.Fatalf("%s %s: metric RTP=%d, observed plaintext RTP=%d in %d packets (must exclude SRTP and TURN overhead, include retransmits once)", label, v.direction, got, v.bytes, v.packets)
		}
		other := "internal"
		if network == other {
			other = "external"
		}
		if treeDelta(t, before, after, "bridge_upstream_bytes_total", v.direction, other) != 0 {
			t.Fatalf("%s: RTP was also attributed to %s", label, other)
		}
	}
}

// This signaling proxy changes only the test network route. The SFU still
// verifies the original JWT; Bridge still verifies a trusted WSS certificate.
func treeSignalProxy(t *testing.T, cert tls.Certificate, sfu *e2eSFU, probe *treeUDP, forceRelay bool) string {
	t.Helper()
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	var connections sync.Map
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		target, _ := url.Parse(sfu.URL)
		target.Path, target.RawQuery = r.URL.Path, r.URL.RawQuery
		if err := treeRewriteJoin(target, probe, !forceRelay); err != nil {
			http.Error(w, "invalid test join request", http.StatusBadRequest)
			probe.report(err)
			return
		}
		header := make(http.Header)
		header.Set("Authorization", r.Header.Get("Authorization"))
		upstream, response, err := websocket.DefaultDialer.DialContext(r.Context(), target.String(), header)
		if err != nil {
			if response != nil {
				_ = response.Body.Close()
			}
			http.Error(w, "test upstream unavailable", http.StatusBadGateway)
			probe.report(fmt.Errorf("signaling upstream: %w", err))
			return
		}
		defer upstream.Close()
		connections.Store(upstream, struct{}{})
		defer connections.Delete(upstream)
		downstream, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			probe.report(err)
			return
		}
		defer downstream.Close()
		connections.Store(downstream, struct{}{})
		defer connections.Delete(downstream)
		done := make(chan struct{})
		go func() {
			defer close(done)
			defer upstream.Close()
			for {
				kind, data, err := downstream.ReadMessage()
				if err != nil {
					return
				}
				var request livekit.SignalRequest
				if kind == websocket.BinaryMessage {
					if err = proto.Unmarshal(data, &request); err != nil {
						probe.report(err)
						return
					}
					if offer := request.GetOffer(); offer != nil {
						probe.recordCodecs(offer.Sdp)
						if !forceRelay {
							offer.Sdp = treeRemoveCandidates(offer.Sdp)
						}
					}
					if !forceRelay {
						// Let ICE discover only the UDP proxy's peer-reflexive
						// address; the real host candidates would bypass it.
						if request.GetTrickle() != nil {
							continue
						}
						if answer := request.GetAnswer(); answer != nil {
							answer.Sdp = treeRemoveCandidates(answer.Sdp)
						}
					}
					data, err = proto.Marshal(&request)
					if err != nil {
						probe.report(err)
						return
					}
				}
				if err = upstream.WriteMessage(kind, data); err != nil {
					return
				}
			}
		}()
		defer func() { _ = downstream.Close(); _ = upstream.Close(); <-done }()
		for {
			kind, data, err := upstream.ReadMessage()
			if err != nil {
				return
			}
			if kind == websocket.BinaryMessage {
				var message livekit.SignalResponse
				if err = proto.Unmarshal(data, &message); err != nil {
					probe.report(err)
					return
				}
				if forceRelay {
					if join := message.GetJoin(); join != nil {
						if join.ClientConfiguration == nil {
							join.ClientConfiguration = &livekit.ClientConfiguration{}
						}
						join.ClientConfiguration.ForceRelay = livekit.ClientConfigSetting_ENABLED
						iceServers := join.IceServers[:0]
						for _, ice := range join.IceServers {
							urls := ice.Urls[:0]
							for _, u := range ice.Urls {
								if strings.HasPrefix(u, "turn:") && strings.Contains(u, ":"+strconv.Itoa(sfu.TurnPort)) && !strings.Contains(u, "transport=tcp") {
									urls = append(urls, "turn:127.0.0.1:"+strconv.Itoa(probe.conn.LocalAddr().(*net.UDPAddr).Port)+"?transport=udp")
								}
							}
							ice.Urls = urls
							if len(urls) != 0 {
								iceServers = append(iceServers, ice)
							}
						}
						join.IceServers = iceServers
					}
				} else {
					if join := message.GetJoin(); join != nil {
						join.IceServers = nil
					}
					if offer := message.GetOffer(); offer != nil {
						offer.Sdp = treeRewriteSDP(offer.Sdp, sfu.ICEPort, probe.conn.LocalAddr().(*net.UDPAddr).Port)
					}
					if answer := message.GetAnswer(); answer != nil {
						answer.Sdp = treeRewriteSDP(answer.Sdp, sfu.ICEPort, probe.conn.LocalAddr().(*net.UDPAddr).Port)
					}
					if trickle := message.GetTrickle(); trickle != nil {
						var candidate webrtc.ICECandidateInit
						if json.Unmarshal([]byte(trickle.CandidateInit), &candidate) != nil {
							probe.report(fmt.Errorf("invalid SFU ICE candidate"))
							return
						}
						candidate.Candidate = treeRewriteCandidate(candidate.Candidate, sfu.ICEPort, probe.conn.LocalAddr().(*net.UDPAddr).Port)
						if candidate.Candidate == "" {
							continue
						}
						raw, err := json.Marshal(candidate)
						if err != nil {
							probe.report(err)
							return
						}
						trickle.CandidateInit = string(raw)
					}
				}
				data, err = proto.Marshal(&message)
				if err != nil {
					probe.report(err)
					return
				}
			}
			if err = downstream.WriteMessage(kind, data); err != nil {
				return
			}
		}
	}))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	server.StartTLS()
	t.Cleanup(func() {
		connections.Range(func(key, _ any) bool { _ = key.(*websocket.Conn).Close(); return true })
		server.Close()
	})
	return "wss" + strings.TrimPrefix(server.URL, "https")
}
func treeRewriteSDP(sdp string, old, next int) string {
	lines := strings.Split(sdp, "\r\n")
	result := lines[:0]
	for _, line := range lines {
		if strings.HasPrefix(line, "a=candidate:") {
			candidate := treeRewriteCandidate(strings.TrimPrefix(line, "a="), old, next)
			if candidate == "" {
				continue
			}
			line = "a=" + candidate
		}
		result = append(result, line)
	}
	return strings.Join(result, "\r\n")
}
func treeRewriteCandidate(candidate string, old, next int) string {
	parts := strings.Fields(candidate)
	if len(parts) >= 6 && strings.EqualFold(parts[2], "udp") && parts[5] == strconv.Itoa(old) {
		parts[4], parts[5] = "127.0.0.1", strconv.Itoa(next)
		return strings.Join(parts, " ")
	}
	return ""
}
func (p *treeUDP) recordCodecs(sdp string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for line := range strings.SplitSeq(sdp, "\n") {
		if !strings.HasPrefix(line, "a=rtpmap:") {
			continue
		}
		parts := strings.Fields(strings.TrimPrefix(line, "a=rtpmap:"))
		if len(parts) != 2 {
			continue
		}
		pt, err := strconv.ParseUint(parts[0], 10, 7)
		if err != nil {
			continue
		}
		codec := strings.ToLower(parts[1])
		if strings.HasPrefix(codec, "vp9/") {
			p.videoPT[uint8(pt)] = true
		}
		if strings.HasPrefix(codec, "rtx/") {
			p.rtxPT[uint8(pt)] = true
		}
	}
}

func treeRemoveCandidates(sdp string) string {
	lines := strings.Split(sdp, "\r\n")
	lines = slices.DeleteFunc(lines, func(line string) bool { return strings.HasPrefix(line, "a=candidate:") })
	return strings.Join(lines, "\r\n")
}

func treeRewriteJoin(target *url.URL, probe *treeUDP, stripCandidates bool) error {
	query := target.Query()
	encoded := query.Get("join_request")
	if encoded == "" {
		return nil
	}
	raw, err := base64.URLEncoding.DecodeString(encoded)
	if err != nil {
		return fmt.Errorf("decode test join envelope: %w", err)
	}
	var wrapped livekit.WrappedJoinRequest
	if err := proto.Unmarshal(raw, &wrapped); err != nil {
		return fmt.Errorf("decode test join envelope: %w", err)
	}
	body := wrapped.JoinRequest
	if wrapped.Compression == livekit.WrappedJoinRequest_GZIP {
		reader, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			return err
		}
		body, err = io.ReadAll(reader)
		closeErr := reader.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
	}
	var join livekit.JoinRequest
	if err := proto.Unmarshal(body, &join); err != nil {
		return err
	}
	if join.PublisherOffer != nil {
		probe.recordCodecs(join.PublisherOffer.Sdp)
		if stripCandidates {
			join.PublisherOffer.Sdp = treeRemoveCandidates(join.PublisherOffer.Sdp)
		}
	}
	body, err = proto.Marshal(&join)
	if err != nil {
		return err
	}
	if wrapped.Compression == livekit.WrappedJoinRequest_GZIP {
		var compressed bytes.Buffer
		writer := gzip.NewWriter(&compressed)
		if _, err := writer.Write(body); err != nil {
			return err
		}
		if err := writer.Close(); err != nil {
			return err
		}
		body = compressed.Bytes()
	}
	wrapped.JoinRequest = body
	raw, err = proto.Marshal(&wrapped)
	if err != nil {
		return err
	}
	query.Set("join_request", base64.URLEncoding.EncodeToString(raw))
	target.RawQuery = query.Encode()
	return nil
}
