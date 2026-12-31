package roomcontrol

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestControlStreamRejectsUnboundOrAmbiguousFrames(t *testing.T) {
	const command = "8b991692-05f0-4b25-a457-fe1a038079fe"
	const instance = "6d8caa86-65b4-4356-a9de-bb1f26cb550c"
	frame := func(msg proto.Message) []byte {
		data, err := proto.Marshal(msg)
		require.NoError(t, err)
		return data
	}
	ready := frame(&EdgeMessage{Payload: &EdgeMessage_Ready{Ready: &Ready{}}})
	require.Equal(t, []byte{10, 0}, ready, "canonical encoding of the empty Ready envelope")
	who := &Ref{UserId: "alice", SessionId: "session-alice", ParticipantSid: "PA_a"}
	member := &Member{Who: who, Permissions: &WireRights{}}
	snapshot := func(id string, people ...*Member) []byte {
		return frame(&OriginMessage{Payload: &OriginMessage_Snapshot{Snapshot: &RoomSnapshot{
			MeetingId: "meeting", OriginId: "origin", EdgeId: "edge", CommandId: id, BridgeInstanceId: instance, Participants: people,
		}}})
	}
	initial := snapshot(command, member)
	joined := frame(&EdgeMessage{Payload: &EdgeMessage_JoinedMember{JoinedMember: &Joined{Who: who, Defaults: &WireRights{}}}})
	for _, tc := range []struct {
		name, node     string
		first, invalid []byte
	}{
		{"unknown branch", "origin", nil, []byte{0x7a, 0}},
		{"two branches", "origin", nil, append(ready, ready...)},
		{"unknown nested field", "origin", nil, []byte{10, 2, 8, 1}},
		{"opposite direction", "origin", nil, initial},
		{"before ready", "origin", nil, joined},
		{"second ready", "origin", ready, ready},
		{"empty", "edge", nil, nil},
		{"oversized", "edge", nil, make([]byte, maxFrame+1)},
		{"wrong pair", "edge", nil, snapshot(instance)},
		{"duplicate member", "edge", nil, snapshot(command, member, member)},
		{"missing rights", "edge", nil, snapshot(command, &Member{Who: who})},
		{"second snapshot", "edge", initial, initial},
		{"missing session", "edge", nil, snapshot(command, &Member{Who: &Ref{UserId: "alice", ParticipantSid: "PA_a"}, Permissions: &WireRights{}})},
		{"wrong sid", "edge", initial, frame(&OriginMessage{Payload: &OriginMessage_HandChanged{HandChanged: &SetHand{Actor: &Ref{UserId: "alice", SessionId: "session-alice", ParticipantSid: "PA_b"}, Raised: true}}})},
		{"wrong session", "edge", initial, frame(&OriginMessage{Payload: &OriginMessage_HandChanged{HandChanged: &SetHand{Actor: &Ref{UserId: "alice", SessionId: "session-old", ParticipantSid: "PA_a"}, Raised: true}}})},
		{"bad source", "origin", ready, frame(&EdgeMessage{Payload: &EdgeMessage_SetPermission{SetPermission: &SetPermission{Actor: who, Target: who, Source: "screen_audio"}}})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := controlRoom(t, tc.node)
			stopped := make(chan struct{})
			l, err := r.AttachLink("origin", "edge", command, instance, func([]byte) error { return nil }, func() { close(stopped) })
			require.NoError(t, err)
			if tc.first != nil {
				require.NoError(t, l.Receive(tc.first))
			}
			require.Error(t, l.Receive(tc.invalid))
			awaitControl(t, stopped)
			require.Error(t, l.Receive(ready), "failed links may not resume")
		})
	}
}
