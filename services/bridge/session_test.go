package main

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pion/webrtc/v4"
)

const controlTestTimeout = 5 * time.Second

func controlTestReceive[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	timer := time.NewTimer(controlTestTimeout)
	defer timer.Stop()
	select {
	case value := <-ch:
		return value
	case <-timer.C:
		t.Fatalf("timed out waiting for %s", what)
		var zero T
		return zero
	}
}

type controlTestPeer struct {
	publisher *webrtc.PeerConnection
	remote    *webrtc.PeerConnection
	channels  chan *webrtc.DataChannel
	messages  chan webrtc.DataChannelMessage
	opened    chan struct{}
}

func newControlTestPeer(t *testing.T) *controlTestPeer {
	t.Helper()
	settings := webrtc.SettingEngine{}
	settings.SetIncludeLoopbackCandidate(true)
	settings.SetIPFilter(func(ip net.IP) bool { return ip.IsLoopback() })
	settings.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
	api := webrtc.NewAPI(webrtc.WithSettingEngine(settings))
	makePC := func() *webrtc.PeerConnection {
		pc, err := api.NewPeerConnection(webrtc.Configuration{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = pc.Close() })
		return pc
	}
	p := &controlTestPeer{
		publisher: makePC(), remote: makePC(),
		channels: make(chan *webrtc.DataChannel, 2),
		messages: make(chan webrtc.DataChannelMessage, 256),
		opened:   make(chan struct{}),
	}
	var once sync.Once
	p.remote.OnDataChannel(func(dc *webrtc.DataChannel) {
		dc.OnMessage(func(msg webrtc.DataChannelMessage) { p.messages <- msg })
		dc.OnOpen(func() { once.Do(func() { close(p.opened) }) })
		p.channels <- dc
	})
	return p
}

func (p *controlTestPeer) connect(t *testing.T) *webrtc.DataChannel {
	t.Helper()
	offer, err := p.publisher.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	gathered := webrtc.GatheringCompletePromise(p.publisher)
	if err := p.publisher.SetLocalDescription(offer); err != nil {
		t.Fatal(err)
	}
	controlTestReceive(t, gathered, "publisher ICE candidates")
	if err := p.remote.SetRemoteDescription(*p.publisher.LocalDescription()); err != nil {
		t.Fatal(err)
	}
	answer, err := p.remote.CreateAnswer(nil)
	if err != nil {
		t.Fatal(err)
	}
	gathered = webrtc.GatheringCompletePromise(p.remote)
	if err := p.remote.SetLocalDescription(answer); err != nil {
		t.Fatal(err)
	}
	controlTestReceive(t, gathered, "remote ICE candidates")
	if err := p.publisher.SetRemoteDescription(*p.remote.LocalDescription()); err != nil {
		t.Fatal(err)
	}
	dc := controlTestReceive(t, p.channels, "DCEP channel")
	controlTestReceive(t, p.opened, "remote DCEP open")
	if dc.Label() != "vks.roomcontrol.v3" || !dc.Ordered() || dc.Negotiated() || dc.MaxRetransmits() != nil || dc.MaxPacketLifeTime() != nil {
		t.Fatalf("unexpected room-control DCEP parameters: label=%q ordered=%v negotiated=%v retransmits=%v lifetime=%v", dc.Label(), dc.Ordered(), dc.Negotiated(), dc.MaxRetransmits(), dc.MaxPacketLifeTime())
	}
	return dc
}

func controlTestFailure() (chan error, func(error)) {
	failed := make(chan error, 1)
	return failed, func(err error) {
		select {
		case failed <- err:
		default:
		}
	}
}

func controlTestWriter(t *testing.T, c *control) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = c.write(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		controlTestReceive(t, done, "control writer cancellation")
	})
}

// The destination is deliberately not negotiated yet. Waiting for the complete
// queue also proves its writer has not consumed a frame before DCEP opens.
func controlTestAwaitQueue(t *testing.T, c *control, count int, failed <-chan error) {
	t.Helper()
	timer := time.NewTimer(controlTestTimeout)
	defer timer.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for len(c.queue) != count {
		select {
		case err := <-failed:
			t.Fatalf("control failed before destination opened: %v", err)
		case <-timer.C:
			t.Fatalf("early messages did not reach unopened destination: queued=%d want=%d", len(c.queue), count)
		case <-tick.C:
		}
	}
}

func controlTestFrames() [][]byte {
	frames := make([][]byte, 128)
	frames[0] = []byte{0xa5}
	frames[1] = bytes.Repeat([]byte{0x3c}, 16384)
	for i := 2; i < len(frames); i++ {
		frames[i] = make([]byte, 8)
		binary.BigEndian.PutUint64(frames[i], uint64(i))
	}
	return frames
}

func controlTestSend(t *testing.T, dc *webrtc.DataChannel, frames [][]byte) {
	t.Helper()
	for i, frame := range frames {
		if err := dc.Send(frame); err != nil {
			t.Fatalf("send frame %d: %v", i, err)
		}
	}
}

func controlTestFramesEqual(t *testing.T, received <-chan webrtc.DataChannelMessage, frames [][]byte) {
	t.Helper()
	for i, want := range frames {
		msg := controlTestReceive(t, received, "relayed binary frame")
		if msg.IsString || !bytes.Equal(msg.Data, want) {
			t.Fatalf("frame %d changed or arrived out of order: text=%v size=%d want-size=%d", i, msg.IsString, len(msg.Data), len(want))
		}
	}
}

func TestControlEarlyDCEPFIFOBothDirections(t *testing.T) {
	for early := range 2 {
		t.Run(fmt.Sprintf("early-source-%d", early), func(t *testing.T) {
			controls := [2]*control{newControl(), newControl()}
			peers := [2]*controlTestPeer{newControlTestPeer(t), newControlTestPeer(t)}
			failed, fail := controlTestFailure()
			for i := range controls {
				if err := controls[i].attach(peers[i].publisher, controls[1-i], fail); err != nil {
					t.Fatal(err)
				}
				controlTestWriter(t, controls[i])
			}
			source := peers[early].connect(t)
			controlTestReceive(t, controls[early].open, "source publisher channel open")
			frames := controlTestFrames()
			controlTestSend(t, source, frames)
			controlTestAwaitQueue(t, controls[1-early], len(frames), failed)

			destination := peers[1-early].connect(t)
			controlTestFramesEqual(t, peers[1-early].messages, frames)
			controlTestSend(t, destination, frames)
			controlTestFramesEqual(t, peers[early].messages, frames)

			// An ordered fence catches duplicate delivery of any earlier frame.
			fence := [][]byte{[]byte("after-all-frames")}
			controlTestSend(t, source, fence)
			controlTestSend(t, destination, fence)
			controlTestFramesEqual(t, peers[1-early].messages, fence)
			controlTestFramesEqual(t, peers[early].messages, fence)
			select {
			case err := <-failed:
				t.Fatalf("valid binary control traffic failed: %v", err)
			default:
			}
		})
	}
}

func TestControlEnqueueBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name string
		msg  webrtc.DataChannelMessage
		ok   bool
	}{
		{name: "empty", msg: webrtc.DataChannelMessage{}},
		{name: "one-byte", msg: webrtc.DataChannelMessage{Data: []byte{1}}, ok: true},
		{name: "maximum", msg: webrtc.DataChannelMessage{Data: bytes.Repeat([]byte{2}, 16384)}, ok: true},
		{name: "too-large", msg: webrtc.DataChannelMessage{Data: make([]byte, 16385)}},
		{name: "text", msg: webrtc.DataChannelMessage{IsString: true, Data: []byte("control")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newControl()
			err := c.enqueue(tc.msg)
			if (err == nil) != tc.ok {
				t.Fatalf("enqueue error=%v want-success=%v", err, tc.ok)
			}
			if tc.ok {
				if got := controlTestReceive(t, c.queue, "validated frame"); !bytes.Equal(got, tc.msg.Data) {
					t.Fatal("enqueue modified binary frame")
				}
			} else {
				select {
				case <-c.queue:
					t.Fatal("invalid frame was queued")
				default:
				}
			}
		})
	}
}

func TestControlQueueOverflowPreservesFIFO(t *testing.T) {
	c := newControl()
	frames := controlTestFrames()
	for _, frame := range frames {
		if err := c.enqueue(webrtc.DataChannelMessage{Data: frame}); err != nil {
			t.Fatalf("queue rejected one of the first 128 messages: %v", err)
		}
	}
	if err := c.enqueue(webrtc.DataChannelMessage{Data: []byte("129")}); err == nil {
		t.Fatal("full queue accepted a 129th message")
	}
	for i, want := range frames {
		if got := controlTestReceive(t, c.queue, "queued frame"); !bytes.Equal(got, want) {
			t.Fatalf("overflow changed queued frame %d", i)
		}
	}
	if err := c.enqueue(webrtc.DataChannelMessage{Data: []byte("after-drain")}); err != nil {
		t.Fatal(err)
	}
	if got := controlTestReceive(t, c.queue, "frame after drain"); string(got) != "after-drain" {
		t.Fatal("queue did not recover after drain")
	}
}

func TestControlCanSendBufferedLimit(t *testing.T) {
	for _, tc := range []struct {
		name     string
		buffered uint64
		size     int
		want     bool
	}{
		{"empty", 0, 1, true},
		{"exact-limit", (1 << 20) - 16384, 16384, true},
		{"one-byte-over", (1 << 20) - 16384 + 1, 16384, false},
		{"already-full", 1 << 20, 1, false},
		{"already-over", (1 << 20) + 1, 1, false},
		{"addition-overflow", math.MaxUint64, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := canSend(tc.buffered, tc.size); got != tc.want {
				t.Fatalf("canSend(%d, %d)=%v want=%v", tc.buffered, tc.size, got, tc.want)
			}
		})
	}
}

func TestControlDCEPInvalidFramesFail(t *testing.T) {
	for _, tc := range []struct {
		name string
		data []byte
		text bool
	}{
		{name: "empty"},
		{name: "too-large", data: make([]byte, 16385)},
		{name: "text", data: []byte("not-binary"), text: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newControlTestPeer(t)
			source, target := newControl(), newControl()
			failed, fail := controlTestFailure()
			if err := source.attach(p.publisher, target, fail); err != nil {
				t.Fatal(err)
			}
			dc := p.connect(t)
			var err error
			if tc.text {
				err = dc.SendText(string(tc.data))
			} else {
				err = dc.Send(tc.data)
			}
			if err != nil {
				t.Fatalf("sending invalid application frame over valid DCEP: %v", err)
			}
			if err := controlTestReceive(t, failed, "invalid control frame failure"); err == nil {
				t.Fatal("failure callback supplied no error")
			}
			select {
			case <-target.queue:
				t.Fatal("invalid DCEP frame reached relay queue")
			default:
			}
		})
	}
}

func TestControlDCEPOverflowFails(t *testing.T) {
	p := newControlTestPeer(t)
	source, target := newControl(), newControl()
	failed, fail := controlTestFailure()
	if err := source.attach(p.publisher, target, fail); err != nil {
		t.Fatal(err)
	}
	dc := p.connect(t)
	frames := controlTestFrames()
	controlTestSend(t, dc, frames)
	controlTestAwaitQueue(t, target, len(frames), failed)
	if err := dc.Send([]byte("129")); err != nil {
		t.Fatal(err)
	}
	if err := controlTestReceive(t, failed, "real DCEP queue overflow failure"); err == nil {
		t.Fatal("overflow failure callback supplied no error")
	}
	for i, want := range frames {
		if got := controlTestReceive(t, target.queue, "original queued DCEP frame"); !bytes.Equal(got, want) {
			t.Fatalf("DCEP overflow replaced or reordered frame %d", i)
		}
	}
}

func TestControlWriterCanceledBeforeOpen(t *testing.T) {
	p := newControlTestPeer(t)
	c := newControl()
	_, fail := controlTestFailure()
	if err := c.attach(p.publisher, newControl(), fail); err != nil {
		t.Fatal(err)
	}
	if err := c.enqueue(webrtc.DataChannelMessage{Data: []byte("still-queued")}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.write(ctx) }()
	cancel()
	err := controlTestReceive(t, done, "unopened writer cancellation")
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected cancellation error: %v", err)
	}
	if got := controlTestReceive(t, c.queue, "frame retained until open"); string(got) != "still-queued" {
		t.Fatal("writer consumed a frame before its channel opened")
	}
}

func TestControlClosedDCEPFailAndSendError(t *testing.T) {
	p := newControlTestPeer(t)
	c := newControl()
	failed, fail := controlTestFailure()
	if err := c.attach(p.publisher, newControl(), fail); err != nil {
		t.Fatal(err)
	}
	dc := p.connect(t)
	controlTestReceive(t, c.open, "publisher DCEP open")
	if err := dc.Close(); err != nil {
		t.Fatal(err)
	}
	if err := controlTestReceive(t, failed, "DCEP close failure"); err == nil {
		t.Fatal("channel close did not report an error")
	}
	if err := c.enqueue(webrtc.DataChannelMessage{Data: []byte("cannot-send")}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), controlTestTimeout)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.write(ctx) }()
	err := controlTestReceive(t, done, "closed DCEP Send error")
	if err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("closed DCEP write did not fail promptly: %v", err)
	}
}

// A real successful HTTP upgrade followed by silence blocks SDK Join while it
// waits for the SFU's JoinResponse, rather than merely stalling TCP establishment.
func newSilentControlSignalServer(t *testing.T) (*httptest.Server, <-chan struct{}, <-chan struct{}) {
	t.Helper()
	upgraded := make(chan struct{}, 8)
	closed := make(chan struct{}, 8)
	var mu sync.Mutex
	var connections []net.Conn
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Sec-WebSocket-Key")
		if key == "" || !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			http.Error(w, "websocket required", http.StatusBadRequest)
			return
		}
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		mu.Lock()
		connections = append(connections, conn)
		mu.Unlock()
		defer conn.Close()
		sum := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
		if _, err := fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n", base64.StdEncoding.EncodeToString(sum[:])); err != nil {
			return
		}
		if err := rw.Flush(); err != nil {
			return
		}
		upgraded <- struct{}{}
		_, _ = io.Copy(io.Discard, rw)
		closed <- struct{}{}
	}))
	t.Cleanup(func() {
		server.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, conn := range connections {
			_ = conn.Close()
		}
	})
	return server, upgraded, closed
}

func controlTestSessionCleanup(t *testing.T, s *session, cancel context.CancelFunc) func() {
	t.Helper()
	var once sync.Once
	done := make(chan struct{})
	cleanup := func() {
		cancel()
		once.Do(func() {
			go func() {
				s.close()
				close(done)
			}()
		})
		controlTestReceive(t, done, "session cleanup after canceled joins")
	}
	t.Cleanup(cleanup)
	return cleanup
}

func TestSessionCancelStuckSDKJoins(t *testing.T) {
	server, upgraded, closed := newSilentControlSignalServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	url := "ws" + strings.TrimPrefix(server.URL, "http")
	s := newSession(ctx, linkSpec{
		localURL: url, remoteURL: url,
		localToken: "test-local-token", remoteToken: "test-remote-token",
		meeting: "join-cancellation", node: "test-node",
	}, func(error) { cancel() })
	cleanup := controlTestSessionCleanup(t, s, cancel)
	connected := make(chan bool, 1)
	go func() { connected <- s.connect(nil, nil) }()
	controlTestReceive(t, upgraded, "local SDK websocket upgrade")
	controlTestReceive(t, upgraded, "remote SDK websocket upgrade")
	select {
	case ok := <-connected:
		t.Fatalf("silent signaling unexpectedly completed Join: connected=%v", ok)
	default:
	}
	cancel()
	if ok := controlTestReceive(t, connected, "both canceled SDK joins"); ok {
		t.Fatal("canceled session reported connected")
	}
	cleanup()
	controlTestReceive(t, closed, "local SDK signaling socket close")
	controlTestReceive(t, closed, "remote SDK signaling socket close")
}

func TestSessionFailedLegCancelsStuckSDKJoin(t *testing.T) {
	for failingLeg := range 2 {
		t.Run(fmt.Sprintf("failing-leg-%d", failingLeg), func(t *testing.T) {
			silent, upgraded, closed := newSilentControlSignalServer(t)
			reject := make(chan struct{})
			releaseRejection := sync.OnceFunc(func() { close(reject) })
			denied := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				select {
				case <-reject:
					http.Error(w, "test signaling rejection", http.StatusForbidden)
				case <-r.Context().Done():
				}
			}))
			t.Cleanup(denied.Close)
			t.Cleanup(releaseRejection)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			urls := [2]string{
				"ws" + strings.TrimPrefix(silent.URL, "http"),
				"ws" + strings.TrimPrefix(silent.URL, "http"),
			}
			urls[failingLeg] = "ws" + strings.TrimPrefix(denied.URL, "http")
			failed := make(chan error, 1)
			s := newSession(ctx, linkSpec{
				localURL: urls[0], remoteURL: urls[1],
				localToken: "test-local-token", remoteToken: "test-remote-token",
				meeting: "join-failure", node: "test-node",
			}, func(err error) {
				select {
				case failed <- err:
				default:
				}
				cancel()
			})
			cleanup := controlTestSessionCleanup(t, s, cancel)
			connected := make(chan bool, 1)
			go func() { connected <- s.connect(nil, nil) }()
			controlTestReceive(t, upgraded, "other leg's SDK websocket upgrade")
			releaseRejection()
			if err := controlTestReceive(t, failed, "rejected SDK join failure"); err == nil {
				t.Fatal("failed signaling join supplied no error")
			}
			if ok := controlTestReceive(t, connected, "failed session connect"); ok {
				t.Fatal("one failed signaling leg reported a connected session")
			}
			cleanup()
			controlTestReceive(t, closed, "other leg's signaling socket close")
		})
	}
}
