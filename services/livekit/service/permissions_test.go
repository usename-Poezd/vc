package service

import (
	"testing"

	"github.com/livekit/livekit-server/pkg/config"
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
			grants.Attributes = map[string]string{"vks_join_id": "join", "vks_bridge_session": "cmd:instance"}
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
		}
		require.Equal(t, before, grants, "signing must not mutate live grants")
		require.Equal(t, grants.Attributes, refreshed.Attributes)
	}
}
