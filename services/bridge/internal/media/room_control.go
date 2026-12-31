package media

import (
	"errors"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"
	"github.com/pion/webrtc/v4"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	roomControlLabel   = "vks.roomcontrol.v2"
	controlQueueSize   = 128
	controlFrameLimit  = 16384
	controlBufferLimit = 1 << 20
)

var errRoomControl = errors.New("media: room control channel failed")

// Pion передаёт OnMessage отдельный буфер; очередь сохраняет его без копирования.
type controlChannel interface {
	Send([]byte) error
	BufferedAmount() uint64
	ReadyState() webrtc.DataChannelState
	OnOpen(func())
	OnMessage(func(webrtc.DataChannelMessage))
	OnError(func(error))
	OnClose(func())
	Close() error
}

type controlFrame struct {
	data  []byte
	ready bool
}

type roomControl struct {
	s           *session
	channels    [2]controlChannel // Edge, Origin
	queues      [2]chan controlFrame
	opened      chan struct{}
	edgeGreeted chan struct{}
	greeted     chan struct{}
	mu          sync.Mutex
	open        [2]bool
	edgeStarted bool
	ready       atomic.Bool
	closeOnce   sync.Once
	workers     sync.WaitGroup
}

func (s *session) openRoomControl(instance string) (*roomControl, error) {
	id, err := uuid.Parse(instance)
	if err != nil || id.String() != instance {
		return nil, errors.New("media: invalid bridge instance")
	}
	ordered := true
	var channels [2]controlChannel
	for i, room := range []*webrtc.PeerConnection{s.edge.LocalParticipant.GetPublisherPeerConnection(), s.upstream.LocalParticipant.GetPublisherPeerConnection()} {
		dc, err := room.CreateDataChannel(roomControlLabel, &webrtc.DataChannelInit{Ordered: &ordered})
		if err != nil {
			if channels[0] != nil {
				_ = channels[0].Close()
			}
			return nil, errRoomControl
		}
		channels[i] = dc
	}
	return newRoomControl(s, channels, []byte(instance)), nil
}

func newRoomControl(s *session, channels [2]controlChannel, greeting []byte) *roomControl {
	p := &roomControl{
		s: s, channels: channels,
		queues: [2]chan controlFrame{make(chan controlFrame, controlQueueSize), make(chan controlFrame, controlQueueSize)},
		opened: make(chan struct{}), edgeGreeted: make(chan struct{}), greeted: make(chan struct{}),
	}
	// Все обработчики обоих плеч установлены до первого приветствия.
	for i, dc := range channels {
		dc.OnMessage(func(msg webrtc.DataChannelMessage) { p.receive(i, msg) })
		dc.OnError(func(error) { s.fail(errRoomControl) })
		dc.OnClose(func() { s.fail(errRoomControl) })
		dc.OnOpen(func() { p.onOpen(i) })
	}
	for i, dc := range channels {
		switch dc.ReadyState() {
		case webrtc.DataChannelStateOpen:
			p.onOpen(i)
		case webrtc.DataChannelStateClosing, webrtc.DataChannelStateClosed:
			s.fail(errRoomControl)
		}
	}
	p.workers.Add(3)
	go func() {
		defer p.workers.Done()
		<-s.ctx.Done()
		p.close()
	}()
	for i := range channels {
		go p.write(i, greeting)
	}
	return p
}

func (p *roomControl) onOpen(i int) {
	p.mu.Lock()
	if !p.open[i] {
		p.open[i] = true
		if p.open[0] && p.open[1] {
			close(p.opened)
		}
	}
	p.mu.Unlock()
}

// Ready is the empty message in EdgeMessage field 1. Decode its protobuf
// envelope instead of depending on a particular canonical byte encoding.
func isReady(data []byte) bool {
	field, kind, n := protowire.ConsumeTag(data)
	if n < 0 || field != 1 || kind != protowire.BytesType {
		return false
	}
	data = data[n:]
	value, n := protowire.ConsumeBytes(data)
	return n >= 0 && n == len(data) && len(value) == 0
}

func (p *roomControl) receive(from int, msg webrtc.DataChannelMessage) {
	if p.s.ctx.Err() != nil {
		return
	}
	if msg.IsString || len(msg.Data) == 0 || len(msg.Data) > controlFrameLimit {
		p.s.fail(errRoomControl)
		return
	}
	frame := controlFrame{data: msg.Data}
	if from == 0 {
		p.mu.Lock()
		if !p.edgeStarted {
			if !isReady(msg.Data) {
				p.mu.Unlock()
				p.s.fail(errRoomControl)
				return
			}
			p.edgeStarted = true
			frame.ready = true
			// Root deliberately rejects ambiguous/noncanonical control
			// frames. Normalize the validated empty Ready envelope before
			// forwarding, so both sides agree on the readiness gate.
			frame.data = []byte{0x0a, 0x00}
		}
		p.mu.Unlock()
	}
	select {
	case p.queues[1-from] <- frame:
	default:
		p.s.fail(errRoomControl)
	}
}

func (p *roomControl) await(done <-chan struct{}) bool {
	select {
	case <-done:
		return p.s.ctx.Err() == nil
	case <-p.s.ctx.Done():
		return false
	}
}

func (p *roomControl) send(to int, data []byte) bool {
	if p.s.ctx.Err() != nil {
		return false
	}
	dc := p.channels[to]
	if dc.BufferedAmount()+uint64(len(data)) > controlBufferLimit || dc.Send(data) != nil {
		p.s.fail(errRoomControl)
		return false
	}
	return true
}

func (p *roomControl) write(to int, greeting []byte) {
	defer p.workers.Done()
	if !p.await(p.opened) {
		return
	}
	if to == 1 && !p.await(p.edgeGreeted) {
		return
	}
	if !p.send(to, greeting) {
		return
	}
	if to == 0 {
		close(p.edgeGreeted)
	} else {
		close(p.greeted)
	}
	if !p.await(p.greeted) {
		return
	}
	for {
		select {
		case <-p.s.ctx.Done():
			return
		case frame := <-p.queues[to]:
			if !p.send(to, frame.data) {
				return
			}
			if frame.ready {
				p.ready.Store(true)
				p.s.wake()
			}
		}
	}
}

func (p *roomControl) close() {
	p.closeOnce.Do(func() {
		for _, dc := range p.channels {
			_ = dc.Close()
		}
	})
}
