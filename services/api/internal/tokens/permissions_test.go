package tokens

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"dipl/api/internal/meetings"
)

func TestPermissionTransport(t *testing.T) {
	now := time.Now().UTC()
	snapshot := meetings.PermissionSnapshot{Version: 1, NodeID: "edge", MeetingID: "meeting", UserID: "student", JoinID: "join", ParticipantSID: "PA_abc", IssuedAt: now, Revision: 3, Permissions: meetings.MediaPermissions{Camera: true}, ExpiresAt: now.Add(15 * time.Second)}
	for _, tc := range []struct {
		name, reply string
		failure     error
		ok          bool
	}{
		{"acknowledged", "ok", nil, true}, {"denied", "denied", nil, false}, {"malformed", "ok\n", nil, false}, {"lost reply", "", errors.New("timeout"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bus := &audioBroker{connected: true, reply: []byte(tc.reply), requestErr: tc.failure}
			p := Placement{Keys: map[string]LiveKitKey{"edge": {APIKey: "key", Secret: []byte("secret")}}, AudioNATS: bus}
			err := p.ApplyPermissions(context.Background(), snapshot)
			if (err == nil) != tc.ok {
				t.Fatalf("err=%v", err)
			}
			if bus.subject != "permissions.edge.set" || bus.deadline.IsZero() || time.Until(bus.deadline) > time.Second {
				t.Fatalf("wrong destination or timeout: %+v", bus)
			}
			var sent meetings.PermissionSnapshot
			if err := json.Unmarshal(bus.data, &sent); err != nil {
				t.Fatal(err)
			}
			if sent.JoinID != snapshot.JoinID || sent.Revision != 3 || sent.Permissions != snapshot.Permissions || sent.ParticipantSID != snapshot.ParticipantSID {
				t.Fatalf("changed session: %+v", sent)
			}
		})
	}
	for _, mutate := range []func(*meetings.PermissionSnapshot){
		func(s *meetings.PermissionSnapshot) { s.NodeID = "unknown" }, func(s *meetings.PermissionSnapshot) { s.JoinID = "" },
		func(s *meetings.PermissionSnapshot) { s.ParticipantSID = "student" }, func(s *meetings.PermissionSnapshot) { s.Revision = 0 },
		func(s *meetings.PermissionSnapshot) { s.ExpiresAt = s.IssuedAt.Add(time.Second) },
	} {
		s := snapshot
		mutate(&s)
		bus := &audioBroker{connected: true, reply: []byte("ok")}
		p := Placement{Keys: map[string]LiveKitKey{"edge": {APIKey: "key", Secret: []byte("secret")}}, AudioNATS: bus}
		if p.ApplyPermissions(context.Background(), s) == nil || bus.subject != "" {
			t.Fatal("invalid snapshot sent")
		}
	}
}
