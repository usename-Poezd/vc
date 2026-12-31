package rtc

import (
	"time"

	"github.com/pion/webrtc/v4"
	"google.golang.org/protobuf/proto"

	pb "github.com/livekit/livekit-server/pkg/roomcontrol/control"
	"github.com/livekit/livekit-server/pkg/rtc/types"
)

const (
	controlLabel = "vks.roomcontrol.v3"

	// 512 записей с максимальными ID и именами занимают до 343 044 байт.
	controlFrameSize = 384 << 10
)

// Bridge связывает комнату с соседним SFU через одно служебное подключение.
type Bridge struct {
	ID    string
	Owner *ParticipantImpl

	Out  chan *pb.Message
	stop chan struct{}
}

// serve читает сообщения из канала Bridge и запускает отдельную горутину записи.
func (b *Bridge) serve(dc *webrtc.DataChannel) {
	if dc.Negotiated() || !dc.Ordered() || dc.MaxRetransmits() != nil || dc.MaxPacketLifeTime() != nil {
		return
	}

	raw, err := dc.DetachWithDeadline()
	if err != nil {
		return
	}
	defer raw.Close()

	p := b.Owner
	r := p.params.Control

	// Принимаем только первый канал текущего подключения.
	r.mu.Lock()
	if r.bridges[b.ID] != b || b.Out != nil || p.IsClosed() || r.room.IsClosed() {
		r.mu.Unlock()
		return
	}

	b.Out = make(chan *pb.Message, controlQueue)

	// Сначала ставим в очередь полный состав, затем разрешаем рассылку изменений.
	if len(r.participants) > 0 {
		b.Out <- joined(r.roster())
	}
	r.workers.Add(1)
	r.mu.Unlock()

	defer r.workers.Done()

	written := make(chan struct{})
	go func() {
		defer close(written)
		// При остановке записи прерываем чтение, даже если сосед молчит.
		defer func() { _ = raw.SetReadDeadline(time.Now()) }()

		// Один protobuf на кадр. После ошибки прекращаем обмен всей ветвью.
		var buf []byte
		for {
			select {
			case <-b.stop:
				return
			case msg := <-b.Out:
				data, err := proto.MarshalOptions{}.MarshalAppend(buf[:0], msg)
				if err != nil || len(data) > controlFrameSize || dc.BufferedAmount()+uint64(len(data)) > 1<<20 {
					return
				}

				if raw.SetWriteDeadline(time.Now().Add(2*time.Second)) != nil {
					return
				}
				if n, err := raw.Write(data); err != nil || n != len(data) {
					return
				}

				buf = data
			}
		}
	}()

	// Лишний байт позволяет отличить кадр на пределе от слишком большого.
	buf := make([]byte, controlFrameSize+1)
	for {
		n, text, err := raw.ReadDataChannel(buf)
		if err != nil {
			break
		}

		msg := new(pb.Message)
		if text || n > controlFrameSize || proto.Unmarshal(buf[:n], msg) != nil {
			p.params.Logger.Warnw("invalid room control frame", errControl, "linkID", b.ID)
			break
		}

		// Пока читали кадр, комнату могли закрыть или подключить другой Bridge.
		r.mu.Lock()
		if r.bridges[b.ID] != b || r.room.IsClosed() {
			r.mu.Unlock()
			break
		}
		err = r.handle(b, msg)
		r.mu.Unlock()
		if err != nil {
			p.params.Logger.Warnw("invalid room control message", err, "linkID", b.ID)
			break
		}
	}

	r.mu.Lock()
	r.drop(b)
	r.mu.Unlock()

	<-written
	_ = p.Close(true, types.ParticipantCloseReasonDataChannelError, false)
}

// send не блокирует комнату. Если очередь заполнена, комната отключает Bridge.
func (b *Bridge) send(msg *pb.Message) bool {
	select {
	case b.Out <- msg:
		return true
	default:
		return false
	}
}
