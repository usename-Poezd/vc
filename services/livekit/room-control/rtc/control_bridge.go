package rtc

import pb "github.com/livekit/livekit-server/pkg/roomcontrol/control"

const (
	controlLabel     = "vks.roomcontrol.v3"
	controlFrameSize = 16 << 10
)

// Bridge связывает комнату с соседним SFU через выделенный DataChannel.
type Bridge struct {
	ID    string
	Owner *ParticipantImpl

	Out  chan *pb.Message
	stop chan struct{}
}

func (b *Bridge) send(msg *pb.Message) bool {
	select {
	case b.Out <- msg:
		return true
	default:
		return false
	}
}
