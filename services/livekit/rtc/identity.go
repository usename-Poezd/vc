package rtc

import (
	"strings"

	"github.com/livekit/livekit-server/pkg/roomcontrol"
	"github.com/livekit/livekit-server/pkg/rtc/types"
)

func validID(id string) bool {
	return roomcontrol.ValidID(id)
}

// Colons are reserved by the API, not supplied by a publishing client.
func isBridgeIdentity(id string) bool {
	edge, ok := strings.CutPrefix(id, "bridge:")
	return ok && validID(edge)
}

func serviceParticipant(p types.LocalParticipant) bool {
	id := string(p.Identity())
	return isBridgeIdentity(id) || p.IsRecorder() && strings.HasPrefix(id, "recorder:")
}
