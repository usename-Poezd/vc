package rtc

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/livekit/livekit-server/pkg/roomcontrol"
	"github.com/livekit/protocol/auth"
	"github.com/stretchr/testify/require"
)

func TestControlReceiverIncarnation(t *testing.T) {
	t.Setenv("NODE_ID", "root-test")
	epoch := controlProcessStartedAt()
	require.Positive(t, epoch)
	for _, format := range []byte{'g', 'f'} {
		require.NoError(t, ControlIncarnation("root-test", strconv.FormatFloat(epoch, format, -1, 64)))
	}
	for _, invalid := range []string{"NaN", "Inf", "-1", "0", "", strconv.FormatFloat(epoch-1, 'f', -1, 64)} {
		require.Error(t, ControlIncarnation("root-test", invalid))
	}
}
func TestControlDeliveryBoundsAndFailure(t *testing.T) {
	failure := errors.New("closed browser transport")
	calls := 0
	event := roomcontrol.ControlEvent{Event: "room_ended"}
	require.ErrorIs(t, sendControlEvent(event, func(frame []byte) error {
		calls++
		var decoded roomcontrol.ControlEvent
		require.NoError(t, json.Unmarshal(frame, &decoded))
		require.Equal(t, event.Event, decoded.Event)
		return failure
	}), failure)
	require.Equal(t, 1, calls)
	event = roomcontrol.ControlEvent{Event: "snapshot", Participation: &roomcontrol.Participation{Roster: []string{strings.Repeat("a", 65536)}}}
	require.Error(t, sendControlEvent(event, func([]byte) error { t.Fatal("oversized frame was sent"); return nil }))
}

func TestControlPrivateAttributesAndClosedClaims(t *testing.T) {
	t.Setenv("NODE_ID", "edge-test")
	attrs := map[string]string{
		"vks_session_id": "11111111-2222-4333-8444-abcdefabcdef", "vks_root_id": "mr-1", "vks_root_started_at": "1",
		"vks_is_host": "false", "vks_default_microphone": "true", "vks_default_camera": "false", "vks_default_screen": "false", "label": "public",
	}
	grants := &auth.ClaimGrants{Name: "Guest", Attributes: attrs, Video: &auth.VideoGrant{RoomJoin: true, Room: "meeting"}}
	grants.Video.SetCanSubscribe(true)
	grants.Video.SetCanPublish(false)
	grants.Video.SetCanPublishData(false)
	grants.Video.SetCanUpdateOwnMetadata(false)
	claims, err := ControlClaims("guest", "meeting", grants)
	require.NoError(t, err)
	require.Equal(t, "Guest", claims.DisplayName)
	require.True(t, claims.Defaults.Microphone)
	require.Equal(t, map[string]string{"label": "public"}, publicControlAttributes(attrs))
	require.Equal(t, "mr-1", attrs["vks_root_id"], "public serialization must preserve immutable signed attributes")
	grants.Video.SetCanPublish(true)
	_, err = ControlClaims("guest", "meeting", grants)
	require.Error(t, err, "a previously permissive JWT must not open a publication window")
}
