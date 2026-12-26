package meetings

import (
	"errors"
	"strings"
)

// ErrAudioDenied means the SFU rejected the requested participant session.
var ErrAudioDenied = errors.New("audio grant denied")

// ValidParticipantSID accepts a bounded LiveKit participant SID, not a user identity.
func ValidParticipantSID(sid string) bool {
	if !strings.HasPrefix(sid, "PA_") || len(sid) <= 3 || len(sid) > 128 {
		return false
	}
	for i := 3; i < len(sid); i++ {
		c := sid[i]
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') {
			return false
		}
	}
	return true
}
