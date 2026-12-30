package routing

import (
	"sync"
	"sync/atomic"

	"github.com/livekit/protocol/livekit"
)

// Signal and RTC share a process on an MR. Only an in-flight resume needs
// a return path across the local relay, before its first signal response.
var bridgeResumes sync.Map // livekit.ConnectionID -> *BridgeResume

type BridgeResume struct {
	id     livekit.ConnectionID
	result atomic.Pointer[BridgeResumeInfo]
}

type BridgeResumeInfo struct {
	Network       string
	ParticipantID livekit.ParticipantID
	RoomID        livekit.RoomID
}

func (b *BridgeResume) bind(id livekit.ConnectionID) {
	b.id = id
	bridgeResumes.Store(id, b)
}

func (b *BridgeResume) Close() {
	bridgeResumes.CompareAndDelete(b.id, b)
}

func (b *BridgeResume) Result() *BridgeResumeInfo {
	return b.result.Load()
}

func ResolveBridgeResume(id livekit.ConnectionID, info BridgeResumeInfo) {
	if pending, ok := bridgeResumes.Load(id); ok {
		pending.(*BridgeResume).result.Store(&info)
	}
}
