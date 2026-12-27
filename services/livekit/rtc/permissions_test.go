package rtc

import (
	"sync/atomic"
	"testing"

	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/rtc/types/typesfakes"
	top5 "github.com/livekit/livekit-server/pkg/top5"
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

func TestPermissionPublicationSourcesAndNoTokenRefresh(t *testing.T) {
	p := permissionParticipant(t)
	var refresh atomic.Int32
	p.OnClaimsChanged(func(types.LocalParticipant) { refresh.Add(1) })
	for mask := range 8 {
		allowed := top5.MediaPermissions{Microphone: mask&1 != 0, Camera: mask&2 != 0, Screen: mask&4 != 0}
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
	p.SetPermission(publicationPermission(p, top5.MediaPermissions{}))
	require.EqualValues(t, 1, refresh.Load())
}

func TestPermissionRevokeOnlyDisallowedTrackAndRejectPublish(t *testing.T) {
	p := permissionParticipant(t)
	p.SetPermission(publicationPermission(p, top5.MediaPermissions{Microphone: true, Camera: true}))
	mic, camera := &typesfakes.FakeMediaTrack{}, &typesfakes.FakeMediaTrack{}
	mic.IDReturns("TR_mic")
	mic.SourceReturns(livekit.TrackSource_MICROPHONE)
	camera.IDReturns("TR_camera")
	camera.SourceReturns(livekit.TrackSource_CAMERA)
	p.UpTrackManager.AddPublishedTrack(mic)
	p.UpTrackManager.AddPublishedTrack(camera)
	p.SetPermission(publicationPermission(p, top5.MediaPermissions{Camera: true}))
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
	s := &slotSession{owner: p, meeting: "meeting"}
	p.slots.Store(s)
	s.startPermissions()
	s.startPermissions()
	require.Nil(t, s.permissions)
}
