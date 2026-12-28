package rtc

import (
	"github.com/livekit/livekit-server/pkg/roomcontrol"
	"github.com/livekit/protocol/livekit"
)

func (p *ParticipantImpl) applyControlPermission(session *roomcontrol.LocalSession, allowed roomcontrol.MediaPermissions) bool {
	if p.IsClosed() || p.controlSession() != session {
		session.Close()
		return false
	}
	permission := publicationPermission(p, allowed)
	p.SetPermission(permission)
	// A false SetPermission result also means identical grants. Verify the
	// actual live owner instead of treating that no-op as an application error.
	if p.IsClosed() || p.controlSession() != session {
		session.Close()
		return false
	}
	return p.ClaimGrants().Video.MatchesPermission(permission)
}

func publicationPermission(p *ParticipantImpl, allowed roomcontrol.MediaPermissions) *livekit.ParticipantPermission {
	permission := p.ClaimGrants().Video.ToPermission()
	permission.CanSubscribe = true
	permission.CanPublishData = false
	permission.CanUpdateMetadata = false
	permission.CanPublishSources = nil
	if allowed.Microphone {
		permission.CanPublishSources = append(permission.CanPublishSources, livekit.TrackSource_MICROPHONE)
	}
	if allowed.Camera {
		permission.CanPublishSources = append(permission.CanPublishSources, livekit.TrackSource_CAMERA)
	}
	if allowed.Screen {
		permission.CanPublishSources = append(permission.CanPublishSources, livekit.TrackSource_SCREEN_SHARE)
	}
	// An empty source list with CanPublish=true means every source in LiveKit.
	permission.CanPublish = len(permission.CanPublishSources) > 0
	return permission
}
