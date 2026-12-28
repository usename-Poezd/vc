package rtc

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/livekit/livekit-server/pkg/roomcontrol"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/rtc/types/typesfakes"
	"github.com/livekit/protocol/livekit"
	"github.com/stretchr/testify/require"
)

func permissionParticipant(t *testing.T) *ParticipantImpl {
	t.Helper()
	p := newParticipantForTestWithOpts("alice", &participantOpts{permissions: &livekit.ParticipantPermission{CanSubscribe: true}, protocolVersion: types.CurrentProtocol})
	grants := p.ClaimGrants().Clone()
	grants.Attributes = map[string]string{"vks_join_id": "join"}
	p.grants.Store(grants)
	t.Cleanup(func() { _ = p.Close(true, types.ParticipantCloseReasonClientRequestLeave, false); <-p.CloseDone() })
	return p
}

func TestControlDisplayNameSize(t *testing.T) {
	makeSnapshot := func() roomcontrol.ControlEvent {
		participants := []roomcontrol.ControlParticipant{
			{User: "guest_000", SID: "PA_guest", Permissions: roomcontrol.MediaPermissions{Microphone: true}},
		}
		p := &roomcontrol.Participation{
			Host: true, Hands: []roomcontrol.Hand{{User: "guest_000"}},
			Roster: []string{"guest_000"}, DisplayNames: map[string]string{"guest_000": "Анна"},
			Participants: &participants, Count: 1,
		}
		p.Self.User = "host"
		p.Roster = append(p.Roster, "host")
		p.Count = len(p.Roster)
		return roomcontrol.ControlEvent{Event: "snapshot", Participation: p}
	}
	check := func(t *testing.T, snapshot roomcontrol.ControlEvent, dropNames bool) {
		t.Helper()
		before, err := json.Marshal(snapshot)
		require.NoError(t, err)
		data, err := marshalControl(snapshot)
		require.NoError(t, err)
		require.LessOrEqual(t, len(data), 65536)
		var got roomcontrol.ControlEvent
		require.NoError(t, json.Unmarshal(data, &got))
		expected := snapshot
		participation := *snapshot.Participation
		expected.Participation = &participation
		if dropNames {
			expected.Participation.DisplayNames = nil
			require.NotContains(t, string(data), `"display_names"`)
		} else {
			require.Equal(t, before, data)
		}
		require.Equal(t, expected, got, "roster, rights and SIDs must survive serialization")
		after, err := json.Marshal(snapshot)
		require.NoError(t, err)
		require.Equal(t, before, after, "serialization must not mutate the cached snapshot")
	}
	t.Run("ordinary", func(t *testing.T) {
		check(t, makeSnapshot(), false)
	})
	for _, size := range []int{65535, 65536, 65537} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			snapshot := makeSnapshot()
			p := snapshot.Participation
			p.Host = false
			p.Participants = nil
			p.Self.User = "guest_000"
			p.Self.Hand = true
			p.Roster = []string{"guest_000"}
			// Valid IDs and names; the complete roster fits without labels.
			for i := 1; i < 400; i++ {
				id := fmt.Sprintf("guest_%070d", i)
				p.Roster = append(p.Roster, id)
				p.DisplayNames[id] = strings.Repeat("a", 64)
			}
			p.Count = len(p.Roster)
			full, err := json.Marshal(snapshot)
			require.NoError(t, err)
			excess := len(full) - size
			require.Positive(t, excess)
			for _, id := range p.Roster[1:] {
				remove := min(excess, len(p.DisplayNames[id])-1)
				p.DisplayNames[id] = p.DisplayNames[id][:len(p.DisplayNames[id])-remove]
				excess -= remove
				if excess == 0 {
					break
				}
			}
			require.Zero(t, excess, "fixture must reach the exact byte boundary")
			full, err = json.Marshal(snapshot)
			require.NoError(t, err)
			require.Len(t, full, size)
			check(t, snapshot, size > 65536)
		})
	}
}

func TestPermissionPublicationSourcesAndNoTokenRefresh(t *testing.T) {
	p := permissionParticipant(t)
	var refresh atomic.Int32
	p.OnClaimsChanged(func(types.LocalParticipant) { refresh.Add(1) })
	for mask := range 8 {
		allowed := roomcontrol.MediaPermissions{Microphone: mask&1 != 0, Camera: mask&2 != 0, Screen: mask&4 != 0}
		permission := publicationPermission(p, allowed)
		p.SetPermission(permission)
		grants := p.ClaimGrants().Video
		require.Equal(t, mask != 0, grants.GetCanPublish())
		require.Equal(t, allowed.Microphone, grants.GetCanPublishSource(livekit.TrackSource_MICROPHONE))
		require.Equal(t, allowed.Camera, grants.GetCanPublishSource(livekit.TrackSource_CAMERA))
		require.Equal(t, allowed.Screen, grants.GetCanPublishSource(livekit.TrackSource_SCREEN_SHARE))
		require.False(t, grants.GetCanPublishSource(livekit.TrackSource_SCREEN_SHARE_AUDIO))
		require.True(t, grants.GetCanSubscribe())
		require.False(t, grants.GetCanPublishData())
		require.False(t, grants.GetCanUpdateOwnMetadata())
		require.False(t, p.SetPermission(permission), "identical grants are successful no-op")
	}
	require.Zero(t, refresh.Load(), "managed permission changes must not mint JWTs")
	require.Positive(t, p.listener().(*typesfakes.FakeLocalParticipantListener).OnParticipantUpdateCallCount())
	// The default LiveKit callback remains intact for unmanaged participants.
	grants := p.ClaimGrants().Clone()
	delete(grants.Attributes, "vks_join_id")
	p.grants.Store(grants)
	p.SetPermission(publicationPermission(p, roomcontrol.MediaPermissions{}))
	require.EqualValues(t, 1, refresh.Load())
}

func TestPermissionRevokeOnlyDisallowedTrackAndRejectPublish(t *testing.T) {
	p := permissionParticipant(t)
	p.SetPermission(publicationPermission(p, roomcontrol.MediaPermissions{Microphone: true, Camera: true}))
	mic, camera := &typesfakes.FakeMediaTrack{}, &typesfakes.FakeMediaTrack{}
	mic.IDReturns("TR_mic")
	mic.SourceReturns(livekit.TrackSource_MICROPHONE)
	camera.IDReturns("TR_camera")
	camera.SourceReturns(livekit.TrackSource_CAMERA)
	p.UpTrackManager.AddPublishedTrack(mic)
	p.UpTrackManager.AddPublishedTrack(camera)
	p.SetPermission(publicationPermission(p, roomcontrol.MediaPermissions{Camera: true}))
	require.Equal(t, 1, mic.CloseCallCount())
	require.Zero(t, camera.CloseCallCount())
	require.Equal(t, []types.MediaTrack{camera}, p.GetPublishedTracks())
	require.True(t, p.CanSubscribe())
	p.AddTrack(&livekit.AddTrackRequest{Cid: "forbidden", Source: livekit.TrackSource_MICROPHONE, Type: livekit.TrackType_AUDIO})
	p.pendingTracksLock.Lock()
	require.Empty(t, p.pendingTracks["forbidden"], "revoked source must not enter publication pipeline")
	p.pendingTracksLock.Unlock()
}

func TestPermissionUnmanagedProbeDoesNotRegister(t *testing.T) {
	p := newParticipantForTest("probe")
	t.Cleanup(func() { _ = p.Close(true, types.ParticipantCloseReasonClientRequestLeave, false); <-p.CloseDone() })
	r := &Room{}
	require.True(t, r.BindControlParticipant(p, nil))
	require.True(t, r.BindControlParticipant(p, nil))
	require.Nil(t, p.controlSession())
}
