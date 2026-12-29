package media

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/webrtc/v4"
)

const testInstance = "56eab408-5b9d-4c75-9bab-0a6caf1c9406"

type controlSend struct {
	to   int
	data []byte
}

type testControlChannel struct {
	mu        sync.Mutex
	state     webrtc.DataChannelState
	onOpen    func()
	onMessage func(webrtc.DataChannelMessage)
	onError   func(error)
	onClose   func()
	to        int
	sent      chan controlSend
	closed    chan struct{}
	closeOnce sync.Once
	buffered  atomic.Uint64
	sendError atomic.Bool
	gate      <-chan struct{}
	entered   chan struct{}
}

func (c *testControlChannel) Send(data []byte) error {
	c.mu.Lock()
	gate, entered := c.gate, c.entered
	c.mu.Unlock()
	if entered != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
	}
	if gate != nil {
		select {
		case <-gate:
		case <-c.closed:
			return errors.New("closed")
		}
	}
	if c.sendError.Load() {
		return errors.New("send failed")
	}
	select {
	case <-c.closed:
		return errors.New("closed")
	default:
	}
	c.sent <- controlSend{c.to, data}
	return nil
}
func (c *testControlChannel) BufferedAmount() uint64 { return c.buffered.Load() }
func (c *testControlChannel) ReadyState() webrtc.DataChannelState {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}
func (c *testControlChannel) OnOpen(f func()) { c.mu.Lock(); c.onOpen = f; c.mu.Unlock() }
func (c *testControlChannel) OnMessage(f func(webrtc.DataChannelMessage)) {
	c.mu.Lock()
	c.onMessage = f
	c.mu.Unlock()
}
func (c *testControlChannel) OnError(f func(error)) { c.mu.Lock(); c.onError = f; c.mu.Unlock() }
func (c *testControlChannel) OnClose(f func())      { c.mu.Lock(); c.onClose = f; c.mu.Unlock() }
func (c *testControlChannel) Close() error {
	c.closeOnce.Do(func() {
		close(c.closed)
		c.mu.Lock()
		f := c.onClose
		c.state = webrtc.DataChannelStateClosed
		c.mu.Unlock()
		if f != nil {
			f()
		}
	})
	return nil
}
func (c *testControlChannel) open() {
	c.mu.Lock()
	c.state = webrtc.DataChannelStateOpen
	f := c.onOpen
	c.mu.Unlock()
	f()
}
func (c *testControlChannel) receive(data []byte) { c.onMessage(webrtc.DataChannelMessage{Data: data}) }
func (c *testControlChannel) block() (<-chan struct{}, chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	gate := make(chan struct{})
	c.gate, c.entered = gate, make(chan struct{}, 1)
	return c.entered, gate
}

func awaitControl[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("control relay did not advance")
		var zero T
		return zero
	}
}

func newControlTest(t *testing.T) (*roomControl, [2]*testControlChannel, chan controlSend) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	s := &session{ctx: ctx, cancel: cancel, changed: make(chan struct{}, 1), failures: make(chan error, 1)}
	sent := make(chan controlSend, 512)
	var channels [2]*testControlChannel
	for i := range channels {
		channels[i] = &testControlChannel{to: i, sent: sent, closed: make(chan struct{})}
	}
	p := newRoomControl(s, [2]controlChannel{channels[0], channels[1]}, []byte(testInstance))
	t.Cleanup(func() { cancel(); p.close(); p.workers.Wait() })
	return p, channels, sent
}

func openControlTest(t *testing.T, channels [2]*testControlChannel, sent <-chan controlSend) {
	t.Helper()
	channels[0].open()
	channels[1].open()
	for i := range 2 {
		got := awaitControl(t, sent)
		if got.to != i || string(got.data) != testInstance {
			t.Fatalf("greeting = %+v", got)
		}
	}
}

func TestRoomControlOrderedGreetingsAndReadyAfterForwarding(t *testing.T) {
	p, channels, sent := newControlTest(t)
	channels[0].open()
	select {
	case got := <-sent:
		t.Fatalf("greeting before both channels open: %+v", got)
	default:
	}
	channels[1].open()
	for i := range 2 {
		got := awaitControl(t, sent)
		if got.to != i || string(got.data) != testInstance {
			t.Fatalf("greeting = %+v", got)
		}
	}
	if p.ready.Load() {
		t.Fatal("ready without Edge marker")
	}
	entered, gate := channels[1].block()
	channels[0].receive([]byte{0x0a, 0x00})
	awaitControl(t, entered)
	if p.ready.Load() {
		t.Fatal("ready before marker was sent to Origin")
	}
	close(gate)
	got := awaitControl(t, sent)
	if got.to != 1 || !bytes.Equal(got.data, []byte{0x0a, 0x00}) {
		t.Fatalf("marker = %+v", got)
	}
	awaitControl(t, p.s.changed)
	if !p.ready.Load() {
		t.Fatal("forwarded marker did not wake readiness")
	}
	for from := range 2 {
		for i := range 5 {
			channels[from].receive([]byte{byte(i + 1)})
		}
		for i := range 5 {
			got := awaitControl(t, sent)
			if got.to != 1-from || !bytes.Equal(got.data, []byte{byte(i + 1)}) {
				t.Fatalf("FIFO = %+v at %d", got, i)
			}
		}
	}
}

func TestRoomControlDecodesReadyEnvelope(t *testing.T) {
	for _, ready := range [][]byte{
		{0x0a, 0x00},
		{0x0a, 0x80, 0x00}, // Valid protobuf, non-minimal length encoding.
	} {
		p, channels, sent := newControlTest(t)
		openControlTest(t, channels, sent)
		channels[0].receive(ready)
		got := awaitControl(t, sent)
		if got.to != 1 || !bytes.Equal(got.data, []byte{0x0a, 0x00}) {
			t.Fatalf("Ready was not normalized for Root: %+v", got)
		}
		awaitControl(t, p.s.changed)
		if !p.ready.Load() {
			t.Fatal("decoded and forwarded Ready did not authorize the pair")
		}
	}
}

func TestRoomControlRejectsInvalidFrames(t *testing.T) {
	for _, tc := range []struct {
		name string
		from int
		data []byte
		text bool
	}{
		{"wrong marker", 0, []byte{0x12, 0x00}, false},
		{"noncanonical marker", 0, []byte{0x0a, 0x00, 0x00}, false},
		{"text Edge", 0, []byte{0x0a, 0x00}, true},
		{"text Origin", 1, []byte{1}, true},
		{"empty Edge", 0, nil, false},
		{"empty Origin", 1, nil, false},
		{"oversized Edge", 0, make([]byte, controlFrameLimit+1), false},
		{"oversized Origin", 1, make([]byte, controlFrameLimit+1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, channels, sent := newControlTest(t)
			openControlTest(t, channels, sent)
			channels[tc.from].onMessage(webrtc.DataChannelMessage{Data: tc.data, IsString: tc.text})
			awaitControl(t, p.s.ctx.Done())
			for _, dc := range channels {
				awaitControl(t, dc.closed)
			}
			if p.ready.Load() {
				t.Fatal("invalid frame authorized Bridge")
			}
		})
	}
}

func TestRoomControlFailureClosesBothDirections(t *testing.T) {
	for _, kind := range []string{"send", "error", "close", "buffer"} {
		for side := range 2 {
			t.Run(kind+string(rune('0'+side)), func(t *testing.T) {
				p, channels, sent := newControlTest(t)
				openControlTest(t, channels, sent)
				switch kind {
				case "send":
					channels[side].sendError.Store(true)
				case "buffer":
					channels[side].buffered.Store(controlBufferLimit)
				case "error":
					channels[side].onError(errors.New("channel failed"))
				case "close":
					_ = channels[side].Close()
				}
				if kind == "send" || kind == "buffer" {
					data := []byte{1}
					if side == 1 {
						data = []byte{0x0a, 0x00}
					}
					channels[1-side].receive(data)
				}
				awaitControl(t, p.s.ctx.Done())
				for _, dc := range channels {
					awaitControl(t, dc.closed)
				}
			})
		}
	}
}

func TestRoomControlOverflowCancelsInsteadOfDropping(t *testing.T) {
	for to := range 2 {
		t.Run(string(rune('0'+to)), func(t *testing.T) {
			p, channels, sent := newControlTest(t)
			openControlTest(t, channels, sent)
			entered, _ := channels[to].block()
			data := []byte{1}
			if to == 1 {
				data = []byte{0x0a, 0x00}
			}
			channels[1-to].receive(data)
			awaitControl(t, entered)
			for range controlQueueSize {
				channels[1-to].receive([]byte{1})
			}
			if p.s.ctx.Err() != nil {
				t.Fatal("queue rejected its documented capacity")
			}
			channels[1-to].receive([]byte{1})
			awaitControl(t, p.s.ctx.Done())
			for _, dc := range channels {
				awaitControl(t, dc.closed)
			}
		})
	}
}

func TestRoomControlBufferAndFrameBoundaries(t *testing.T) {
	p, channels, sent := newControlTest(t)
	openControlTest(t, channels, sent)
	data := make([]byte, controlFrameLimit)
	channels[0].buffered.Store(controlBufferLimit - controlFrameLimit)
	channels[1].receive(data)
	got := awaitControl(t, sent)
	if got.to != 0 || !bytes.Equal(got.data, data) {
		t.Fatal("maximum frame at exact buffer limit was not delivered")
	}
	if p.s.ctx.Err() != nil {
		t.Fatal("valid boundary failed")
	}
}

func TestRoomControlCancellationDiscardsQueuedFrames(t *testing.T) {
	p, channels, sent := newControlTest(t)
	openControlTest(t, channels, sent)
	entered, _ := channels[0].block()
	channels[1].receive([]byte{1})
	awaitControl(t, entered)
	channels[1].receive([]byte{2})
	p.s.cancel()
	p.workers.Wait()
	select {
	case got := <-sent:
		t.Fatalf("cancelled queue was sent: %+v", got)
	default:
	}
}

func TestRoomControlChannelStateBeforeHandlerRegistration(t *testing.T) {
	for _, state := range []webrtc.DataChannelState{webrtc.DataChannelStateOpen, webrtc.DataChannelStateClosing, webrtc.DataChannelStateClosed} {
		t.Run(state.String(), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			s := &session{ctx: ctx, cancel: cancel, changed: make(chan struct{}, 1), failures: make(chan error, 1)}
			sent := make(chan controlSend, 4)
			var channels [2]*testControlChannel
			for i := range channels {
				channels[i] = &testControlChannel{to: i, sent: sent, closed: make(chan struct{}), state: state}
			}
			p := newRoomControl(s, [2]controlChannel{channels[0], channels[1]}, []byte(testInstance))
			t.Cleanup(func() { cancel(); p.close(); p.workers.Wait() })
			if state == webrtc.DataChannelStateOpen {
				for i := range 2 {
					got := awaitControl(t, sent)
					if got.to != i || string(got.data) != testInstance {
						t.Fatalf("late handler greeting = %+v", got)
					}
				}
			} else {
				awaitControl(t, ctx.Done())
				for _, dc := range channels {
					awaitControl(t, dc.closed)
				}
			}
		})
	}
}

// Настоящие SCTP-каналы без RTP: в пустой комнате готовность определяется Ready,
// а закрытие любого плеча отзывает оба направления.
func TestRoomControlRealDataChannelsWithoutRTP(t *testing.T) {
	for failedSide := range 2 {
		t.Run(string(rune('0'+failedSide)), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			t.Cleanup(cancel)
			s := &session{ctx: ctx, cancel: cancel, changed: make(chan struct{}, 1), failures: make(chan error, 1)}
			var local [2]controlChannel
			var remote [2]*webrtc.DataChannel
			var received [2]chan []byte
			var opened [2]chan *webrtc.DataChannel
			var peers [2][2]*webrtc.PeerConnection
			var settings webrtc.SettingEngine
			settings.SetIncludeLoopbackCandidate(true)
			settings.SetIPFilter(func(addr net.IP) bool { return addr.IsLoopback() })
			settings.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
			for side := range 2 {
				received[side] = make(chan []byte, 8)
				opened[side] = make(chan *webrtc.DataChannel, 1)
				for i := range 2 {
					pc, err := webrtc.NewAPI(webrtc.WithSettingEngine(settings)).NewPeerConnection(webrtc.Configuration{})
					if err != nil {
						t.Fatal(err)
					}
					peers[side][i] = pc
					t.Cleanup(func() { _ = pc.Close() })
				}
				peers[side][1].OnDataChannel(func(dc *webrtc.DataChannel) {
					dc.OnMessage(func(msg webrtc.DataChannelMessage) { received[side] <- msg.Data })
					dc.OnOpen(func() { opened[side] <- dc })
				})
				ordered := true
				dc, err := peers[side][0].CreateDataChannel(roomControlLabel, &webrtc.DataChannelInit{Ordered: &ordered})
				if err != nil {
					t.Fatal(err)
				}
				local[side] = dc
			}
			p := newRoomControl(s, local, []byte(testInstance))
			t.Cleanup(func() { cancel(); p.close(); p.workers.Wait() })
			for side := range 2 {
				from, to := peers[side][0], peers[side][1]
				negotiate := func(a, b *webrtc.PeerConnection, desc webrtc.SessionDescription) {
					t.Helper()
					gathered := webrtc.GatheringCompletePromise(a)
					if err := a.SetLocalDescription(desc); err != nil {
						t.Fatal(err)
					}
					awaitControl(t, gathered)
					if err := b.SetRemoteDescription(*a.LocalDescription()); err != nil {
						t.Fatal(err)
					}
				}
				offer, err := from.CreateOffer(nil)
				if err != nil {
					t.Fatal(err)
				}
				negotiate(from, to, offer)
				answer, err := to.CreateAnswer(nil)
				if err != nil {
					t.Fatal(err)
				}
				negotiate(to, from, answer)
				remote[side] = awaitControl(t, opened[side])
			}
			for side := range 2 {
				if got := awaitControl(t, received[side]); string(got) != testInstance {
					t.Fatalf("greeting %q", got)
				}
				if remote[side] == nil {
					t.Fatal("receiver channel missing")
				}
			}
			if p.ready.Load() {
				t.Fatal("ready without Edge Ready")
			}
			if err := remote[1].Send([]byte{0x0a, 0x00, 0x01}); err != nil {
				t.Fatal(err)
			}
			if got := awaitControl(t, received[0]); !bytes.Equal(got, []byte{0x0a, 0x00, 0x01}) {
				t.Fatal("Origin frame changed")
			}
			if err := remote[0].Send([]byte{0x0a, 0x00}); err != nil {
				t.Fatal(err)
			}
			if got := awaitControl(t, received[1]); !bytes.Equal(got, []byte{0x0a, 0x00}) {
				t.Fatal("Edge marker changed")
			}
			awaitControl(t, s.changed)
			if !p.ready.Load() {
				t.Fatal("Ready did not become observable")
			}
			if err := remote[0].Send([]byte{0x12, 0x00}); err != nil {
				t.Fatal(err)
			}
			if got := awaitControl(t, received[1]); !bytes.Equal(got, []byte{0x12, 0x00}) {
				t.Fatal("Edge frame changed")
			}
			_ = peers[failedSide][1].Close()
			awaitControl(t, s.ctx.Done())
		})
	}
}
