package service

import (
	"testing"
	"time"

	"github.com/livekit/livekit-server/pkg/config"
	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/livekit-server/pkg/rtc/types/typesfakes"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	"github.com/stretchr/testify/require"
)

func TestPermissionRefreshTokenCannotRestorePublication(t *testing.T) {
	const key, secret = "key", "secret-secret-secret-secret-secret-secret"
	manager := &RoomManager{config: &config.Config{Keys: map[string]string{key: secret}}}
	for _, managed := range []bool{false, true} {
		grants := &auth.ClaimGrants{Video: &auth.VideoGrant{RoomJoin: true}}
		grants.Video.SetCanPublish(true)
		grants.Video.SetCanPublishSources([]livekit.TrackSource{livekit.TrackSource_MICROPHONE})
		if managed {
			grants.Name = "Trusted participant"
			// This is the native mutation performed by Participant.SetPermission
			// after ACTIVE, including the optional metrics/agent flag pointers.
			grants.Video.UpdateFromPermission(&livekit.ParticipantPermission{
				CanPublish: true, CanPublishSources: []livekit.TrackSource{livekit.TrackSource_MICROPHONE},
				CanPublishData: true, CanUpdateMetadata: true,
			})
			grants.Attributes = map[string]string{"vks_session_id": "11111111-2222-4333-8444-abcdefabcdef", "vks_root_id": "mr-1", "vks_bridge_session": "cmd:instance", "vks_is_host": "false", "vks_default_microphone": "false", "vks_default_camera": "false", "vks_default_screen": "false"}
			grants.Attributes["vks_root_started_at"] = "1744499277.87"
		}
		signed := grants.Clone()
		if managed {
			stampJoinRequestTime(&routing.ParticipantInit{Grants: grants}, time.Unix(1744499278, 0))
		}
		before := grants.Clone()
		p := &typesfakes.FakeLocalParticipant{}
		p.APIKeyReturns(key)
		p.ClaimGrantsReturns(grants)
		require.NoError(t, manager.refreshToken(p))
		token, err := auth.ParseAPIToken(p.SendRefreshTokenArgsForCall(0))
		require.NoError(t, err)
		_, refreshed, err := token.Verify(secret)
		require.NoError(t, err)
		require.Equal(t, !managed, refreshed.Video.GetCanPublish())
		if managed {
			require.Empty(t, refreshed.Video.GetCanPublishSources())
			require.Nil(t, refreshed.Video.CanSubscribeMetrics)
			require.Nil(t, refreshed.Video.CanManageAgentSession)
			require.Empty(t, refreshed.Video.CanReceiveSensitiveData)
		}
		require.Equal(t, before, grants, "signing must not mutate live grants")
		require.Equal(t, signed.Attributes, refreshed.Attributes, "transport-only join timestamps must not change refresh admission")
		require.Equal(t, grants.Name, refreshed.Name)
		if managed {
			require.True(t, refreshed.Video.GetCanSubscribe())
			require.False(t, refreshed.Video.GetCanPublishData())
			require.False(t, refreshed.Video.GetCanUpdateOwnMetadata())
		}
	}
}
