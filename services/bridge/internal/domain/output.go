package bridge

import (
	"sync"

	lksdk "github.com/livekit/server-sdk-go/v2"
)

type Output struct {
	connection *Connection
	track      *lksdk.LocalTrack

	mu          sync.Mutex
	publication *lksdk.LocalTrackPublication
}
