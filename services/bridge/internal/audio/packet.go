package audio

import (
	"context"
	"sync"
	"sync/atomic"

	"dipl/bridge/internal/rtpbuf"
)

// Один входной буфер на пакет, не на слушателя. После чтения пакет
// неизменяем: timeline формирует отдельный заголовок, заимствуя payload.
type sharedPacket struct {
	refs atomic.Int32
	rtpbuf.Buffer
}

var packetsPool = sync.Pool{New: func() any { return new(sharedPacket) }}

func acquirePacket() *sharedPacket {
	p := packetsPool.Get().(*sharedPacket)
	p.refs.Store(1)
	return p
}

func (p *sharedPacket) release() {
	if p != nil && p.refs.Add(-1) == 0 {
		packetsPool.Put(p)
	}
}

func (src *input) readPackets(ctx context.Context, packets chan<- incomingPacket) {
	for ctx.Err() == nil {
		p := acquirePacket()
		if err := p.Read(src.track); err != nil {
			p.release()
			return
		}
		select {
		case packets <- incomingPacket{src, p}: // передаём единственную ссылку селектору
		case <-ctx.Done():
			p.release()
			return
		}
	}
}
