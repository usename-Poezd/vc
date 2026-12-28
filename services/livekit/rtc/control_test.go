package rtc

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/livekit/livekit-server/pkg/roomcontrol"
	"github.com/stretchr/testify/require"
)

func TestControlSnapshotParts(t *testing.T) {
	participation := &roomcontrol.Participation{Host: true}
	participation.Self.User = "host"
	participation.Self.Hand = true
	participants := make([]roomcontrol.ControlParticipant, 0, 511)
	for i := range 511 {
		user := fmt.Sprintf("guest_%070d", i)
		participation.Roster = append(participation.Roster, user)
		participants = append(participants, roomcontrol.ControlParticipant{
			User: user, SID: fmt.Sprintf("PA_%070d", i),
			Permissions: roomcontrol.MediaPermissions{Microphone: i%2 == 0, Camera: i%3 == 0, Screen: i%5 == 0},
		})
		if i%3 == 0 {
			participation.Hands = append(participation.Hands, roomcontrol.Hand{User: user})
		}
	}
	participation.Roster = append(participation.Roster, "host")
	participation.Hands = append(participation.Hands, roomcontrol.Hand{User: "host"})
	participation.Count = len(participation.Roster)
	participation.Participants = &participants
	event := roomcontrol.ControlEvent{Event: "snapshot", Participation: participation}
	before, err := json.Marshal(event)
	require.NoError(t, err)
	require.Greater(t, len(before), 65536)
	var roster []string
	var hands []roomcontrol.Hand
	var controls []roomcontrol.ControlParticipant
	parts := 0
	err = sendControlEvent(event, func(frame []byte) error {
		require.LessOrEqual(t, len(frame), 65536)
		var part roomcontrol.ControlEvent
		require.NoError(t, json.Unmarshal(frame, &part))
		require.Equal(t, "snapshot", part.Event)
		require.Equal(t, participation.Self, part.Participation.Self)
		require.True(t, part.Participation.Host)
		require.Equal(t, 32, part.Participation.Count)
		require.Len(t, part.Participation.Roster, 32)
		require.Empty(t, part.Participation.DisplayNames)
		require.Equal(t, parts != 15, part.More)
		for _, hand := range part.Participation.Hands {
			require.Contains(t, part.Participation.Roster, hand.User)
		}
		require.NotNil(t, part.Participation.Participants)
		for _, participant := range *part.Participation.Participants {
			require.Contains(t, part.Participation.Roster, participant.User)
		}
		roster = append(roster, part.Participation.Roster...)
		hands = append(hands, part.Participation.Hands...)
		controls = append(controls, (*part.Participation.Participants)...)
		parts++
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 16, parts)
	require.Equal(t, participation.Roster, roster)
	require.Equal(t, participation.Hands, hands)
	require.Equal(t, participants, controls)
	after, err := json.Marshal(event)
	require.NoError(t, err)
	require.Equal(t, before, after)

	t.Run("delivery failure stops the stream", func(t *testing.T) {
		failure := errors.New("closed browser transport")
		calls := 0
		err := sendControlEvent(event, func([]byte) error {
			calls++
			if calls == 2 {
				return failure
			}
			return nil
		})
		require.ErrorIs(t, err, failure)
		require.Equal(t, 2, calls)
	})
}
