package tokens

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"dipl/api/internal/meetings"

	"github.com/nats-io/nats.go"
)

func TestNativeAudioGrantIsSessionBoundAndAcknowledged(t *testing.T) {
	for _, node := range []string{"origin", "edge"} {
		t.Run(node, func(t *testing.T) {
			broker := &audioBroker{connected: true, reply: []byte("ok")}
			p := Placement{Keys: map[string]LiveKitKey{node: {"key", []byte("secret")}}, AudioNATS: broker}
			before := time.Now().UTC()
			permission, err := p.Audio(context.Background(), node, "meeting", "user", "PA_Current123")
			if err != nil {
				t.Fatal(err)
			}
			after := time.Now().UTC()
			var grant nativeAudioGrant
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(broker.data, &grant); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(broker.data, &fields); err != nil {
				t.Fatal(err)
			}
			if len(fields) != 7 || grant.Version != 1 || grant.NodeID != node || grant.MeetingID != "meeting" ||
				grant.UserID != "user" || grant.ParticipantSID != "PA_Current123" || broker.subject != "audio."+node+".grant" {
				t.Fatal("native grant included legacy data or lost its target session")
			}
			issued, err := time.Parse(time.RFC3339, grant.IssuedAt)
			if err != nil {
				t.Fatal(err)
			}
			expires, err := time.Parse(time.RFC3339, grant.ExpiresAt)
			if err != nil {
				t.Fatal(err)
			}
			if issued.Before(before.Truncate(time.Second)) || issued.After(after) || issued.Nanosecond() != 0 ||
				grant.IssuedAt != issued.UTC().Format(time.RFC3339) || grant.ExpiresAt != expires.UTC().Format(time.RFC3339) ||
				expires.Sub(issued) != 15*time.Second || permission.ExpiresAt != grant.ExpiresAt || permission.AudioMode != "native" {
				t.Fatal("native lease does not match the acknowledged 15-second UTC grant")
			}
			if broker.deadline.Before(before.Add(audioGrantTimeout)) || broker.deadline.After(after.Add(audioGrantTimeout)) {
				t.Fatal("grant request has no bounded one-second deadline")
			}
		})
	}
}

func TestNativeAudioFailsClosedOnMissingOrInvalidAcknowledgement(t *testing.T) {
	for _, tc := range []struct {
		name, reply string
		requestErr  error
		connected   bool
		denied      bool
	}{
		{"denied", "denied", nil, true, true},
		{"empty", "", nil, true, false},
		{"newline", "ok\n", nil, true, false},
		{"JSON", `"ok"`, nil, true, false},
		{"uppercase", "OK", nil, true, false},
		{"unknown", "accepted", nil, true, false},
		{"no responder", "", nats.ErrNoResponders, true, false},
		{"timeout", "", context.DeadlineExceeded, true, false},
		{"disconnected", "ok", nil, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			broker := &audioBroker{connected: tc.connected, reply: []byte(tc.reply), requestErr: tc.requestErr}
			p := Placement{Keys: map[string]LiveKitKey{"edge": {"key", []byte("secret")}}, AudioNATS: broker}
			permission, err := p.Audio(context.Background(), "edge", "meeting", "user", "PA_Current123")
			if err == nil || permission != (meetings.AudioPermission{}) || errors.Is(err, meetings.ErrAudioDenied) != tc.denied {
				t.Fatal("unconfirmed grant returned a successful lease or lost denial semantics")
			}
		})
	}
}

type blockingAudioBroker struct{ audioBroker }

func (b *blockingAudioBroker) RequestWithContext(ctx context.Context, _ string, _ []byte) (*nats.Msg, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestNativeAudioHonorsEarlierRequestCancellation(t *testing.T) {
	broker := &blockingAudioBroker{audioBroker{connected: true}}
	p := Placement{Keys: map[string]LiveKitKey{"edge": {"key", []byte("secret")}}, AudioNATS: broker}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	permission, err := p.Audio(ctx, "edge", "meeting", "user", "PA_Current123")
	if !errors.Is(err, context.DeadlineExceeded) || permission != (meetings.AudioPermission{}) {
		t.Fatal("request cancellation did not stop grant delivery")
	}
}

func TestNativeAudioRejectsInvalidTargetsBeforeNATS(t *testing.T) {
	for _, tc := range []struct{ node, meeting, user, sid string }{
		{"unknown", "meeting", "user", "PA_123"},
		{"edge.*", "meeting", "user", "PA_123"},
		{"edge", "meeting", "audio:slots", "PA_123"},
		{"edge", "audio:meeting:user", "user", "PA_123"},
		{"edge", "meeting", "user", ""},
		{"edge", "meeting", "user", "TR_123"},
		{"edge", "meeting", "user", "PA_" + strings.Repeat("a", 126)},
	} {
		broker := &audioBroker{connected: true, reply: []byte("ok")}
		p := Placement{Keys: map[string]LiveKitKey{"edge": {"key", []byte("secret")}}, AudioNATS: broker}
		permission, err := p.Audio(context.Background(), tc.node, tc.meeting, tc.user, tc.sid)
		if err == nil || permission != (meetings.AudioPermission{}) || broker.subject != "" {
			t.Fatal("invalid grant target reached NATS")
		}
	}
}

func TestJoinAlwaysAdvertisesNativeAudio(t *testing.T) {
		for _, mode := range []string{"conference", "webinar"} {
			for _, speaker := range []bool{false, true} {
				routes := &placementRoutes{}
				p := Placement{RoutePlanner: routes, Keys: map[string]LiveKitKey{
					"origin": {"origin-key", []byte("origin secret")}, "edge": {"edge-key", []byte("edge secret")},
				}}
				connection, err := p.Join(context.Background(), "meeting", "user", speaker, mode)
				if err != nil {
					t.Fatal(err)
				}
				data, err := json.Marshal(connection)
				if err != nil {
					t.Fatal(err)
				}
				var fields map[string]json.RawMessage
				if err := json.Unmarshal(data, &fields); err != nil {
					t.Fatal(err)
				}
				if string(fields["audio_mode"]) != `"native"` {
					t.Fatal("native join omitted its mode")
				}
				wantNode := "edge"
				if mode == "webinar" && speaker {
					wantNode = "origin"
				}
				if connection.NodeID != wantNode || connection.CanPublish != speaker {
					t.Fatal("audio mode changed role-based placement or publish grants")
				}
			}
		}
}
