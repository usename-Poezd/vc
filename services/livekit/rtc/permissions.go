package rtc

import (
	top5 "github.com/livekit/livekit-server/pkg/top5"
	"github.com/livekit/protocol/livekit"
)

func (s *slotSession) startPermissions() {
	s.permissionOnce.Do(func() {
		p := s.owner
		join := p.ClaimGrants().Attributes["vks_join_id"]
		if !top5.ValidID(join) || slotService(p) {
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if p.IsClosed() || p.slots.Load() != s {
			return
		}
		s.permissions = slotBus.Attach(s.meeting, string(p.Identity()), string(p.ID()), func(permissions top5.MediaPermissions) bool {
			if p.IsClosed() || p.slots.Load() != s {
				return false
			}
			p.SetPermission(publicationPermission(p, permissions))
			// SetPermission returns false for identical grants, not an application failure.
			return !p.IsClosed()
		}, func(snapshot top5.ControlSnapshot) { s.sendControl(snapshot) })
	})
}

func publicationPermission(p *ParticipantImpl, allowed top5.MediaPermissions) *livekit.ParticipantPermission {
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
