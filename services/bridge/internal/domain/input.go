package bridge

import (
	"regexp"
	"strings"

	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
)

var idPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

type Input struct {
	connection  *Connection
	participant *lksdk.RemoteParticipant // Непосредственный отправитель, включая соседний Bridge.
	publication *lksdk.RemoteTrackPublication
	track       *webrtc.TrackRemote
	author      string // Исходный пользователь, например alice.
}

// Для пользователя доверяем только его identity. У соседнего Bridge
// исходный автор записан в имени трека.
func sourceIdentity(self string, sender *lksdk.RemoteParticipant, pub *lksdk.RemoteTrackPublication) (string, bool) {
	id := sender.Identity()
	if id == self || sender.Kind() != lksdk.ParticipantStandard || sender.Permissions().GetRecorder() {
		return "", false
	}
	if node, ok := strings.CutPrefix(id, "bridge:"); ok {
		if !idPattern.MatchString(node) {
			return "", false
		}
		id = pub.Name()
	}
	if id == "recorder" || !idPattern.MatchString(id) {
		return "", false
	}
	return id, true
}
