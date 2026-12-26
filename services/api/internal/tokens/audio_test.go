package tokens

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"dipl/api/internal/routing"

	"github.com/golang-jwt/jwt/v5"
)

type audioBroker struct {
	connected            bool
	publishErr, flushErr error
	subject              string
	data                 []byte
	flushed              bool
}

func (b *audioBroker) IsConnected() bool { return b.connected }
func (b *audioBroker) Publish(subject string, data []byte) error {
	b.subject, b.data = subject, data
	return b.publishErr
}
func (b *audioBroker) FlushWithContext(ctx context.Context) error {
	b.flushed = true
	if err := ctx.Err(); err != nil {
		return err
	}
	return b.flushErr
}

func TestAudioCommandAndAllThreeCapabilities(t *testing.T) {
	key := LiveKitKey{"edge-key", []byte("edge signing secret")}
	broker := &audioBroker{connected: true}
	p := Placement{Keys: map[string]LiveKitKey{"edge-1": key}, AudioNATS: broker}
	before := time.Now().UTC().Truncate(time.Second)
	subscriber, err := p.Audio(context.Background(), "edge-1", "meeting", "viewer")
	if err != nil {
		t.Fatal(err)
	}
	after := time.Now().UTC().Truncate(time.Second)
	var cmd audioCommand
	if err := json.Unmarshal(broker.data, &cmd); err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(broker.data, &fields); err != nil {
		t.Fatal(err)
	}
	if len(fields) != 8 || broker.subject != "audio.edge-1.cmd" || !broker.flushed ||
		cmd.Version != 1 || cmd.NodeID != "edge-1" || cmd.MeetingID != "meeting" || cmd.UserID != "viewer" {
		t.Fatal("command leaked fields, used the wrong subject, or did not flush")
	}
	issued, err := time.Parse(time.RFC3339, cmd.IssuedAt)
	if err != nil {
		t.Fatal(err)
	}
	expires, err := time.Parse(time.RFC3339, cmd.ExpiresAt)
	if err != nil {
		t.Fatal(err)
	}
	if issued.Before(before) || issued.After(after) || issued.Nanosecond() != 0 ||
		cmd.IssuedAt != issued.UTC().Format(time.RFC3339) || cmd.ExpiresAt != expires.UTC().Format(time.RFC3339) ||
		expires.Sub(issued) != 15*time.Second {
		t.Fatal("command lifetime is not exactly 15 seconds of UTC time")
	}

	for _, tc := range []struct {
		name, raw, identity, room        string
		publish, subscribe, data, hidden bool
	}{
		{"source", cmd.SourceToken, "audio:source", "meeting", false, true, false, true},
		{"slots", cmd.SlotToken, "audio:slots", "audio:meeting:viewer", true, false, true, false},
		{"subscriber", subscriber, "viewer", "audio:meeting:viewer", false, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			token, err := jwt.Parse(tc.raw, func(*jwt.Token) (any, error) { return key.Secret, nil },
				jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer(key.APIKey), jwt.WithSubject(tc.identity),
				jwt.WithTimeFunc(func() time.Time { return issued }), jwt.WithExpirationRequired())
			if err != nil {
				t.Fatal("invalid signed audio capability")
			}
			claims := token.Claims.(jwt.MapClaims)
			video := claims["video"].(map[string]any)
			if len(claims) != 5 || len(video) != 6 || video["room"] != tc.room || video["roomJoin"] != true ||
				video["canPublish"] != tc.publish || video["canSubscribe"] != tc.subscribe ||
				video["canPublishData"] != tc.data || video["hidden"] != tc.hidden ||
				int64(claims["nbf"].(float64)) != issued.Unix() || int64(claims["exp"].(float64)) != issued.Unix()+60 {
				t.Fatal("audio capability has unsafe grants, identity, room or lifetime")
			}
		})
	}
}

func TestAudioDoesNotReturnSubscriberOnBrokerFailure(t *testing.T) {
	failure := errors.New("broker unavailable")
	for _, tc := range []struct {
		name   string
		broker *audioBroker
	}{
		{"disconnected", &audioBroker{}},
		{"publish failed", &audioBroker{connected: true, publishErr: failure}},
		{"flush failed", &audioBroker{connected: true, flushErr: failure}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := Placement{Keys: map[string]LiveKitKey{"edge": {"key", []byte("secret")}}, AudioNATS: tc.broker}
			token, err := p.Audio(context.Background(), "edge", "meeting", "user")
			if err == nil || token != "" {
				t.Fatal("unconfirmed command returned a subscriber capability")
			}
		})
	}
}

func TestAudioRejectsUnknownNodesAndServiceIdentityInjection(t *testing.T) {
	for _, tc := range []struct{ node, meeting, user string }{
		{"other", "meeting", "user"},
		{"edge.*", "meeting", "user"},
		{"edge", "meeting", "audio:slots"},
		{"edge", "audio:meeting:user", "user"},
	} {
		broker := &audioBroker{connected: true}
		p := Placement{Keys: map[string]LiveKitKey{"edge": {"key", []byte("secret")}}, AudioNATS: broker}
		token, err := p.Audio(context.Background(), tc.node, tc.meeting, tc.user)
		if err == nil || token != "" || broker.subject != "" {
			t.Fatal("untrusted node or service identity caused a command")
		}
	}
}

type placementRoutes struct {
	RoutePlanner
	originOnly bool
}

func (r *placementRoutes) Select(_ context.Context, _ string, originOnly bool) (routing.Node, error) {
	r.originOnly = originOnly
	if originOnly {
		return routing.Node{ID: "origin", URL: "ws://origin"}, nil
	}
	return routing.Node{ID: "edge", URL: "ws://edge"}, nil
}

func TestConferenceSpeakerCanUseEdgeWithoutLosingPublishGrants(t *testing.T) {
	for _, tc := range []struct {
		name, mode string
		speaker    bool
		wantNode   string
	}{
		{"conference speaker", "conference", true, "edge"},
		{"conference viewer", "conference", false, "edge"},
		{"webinar speaker", "webinar", true, "origin"},
		{"webinar viewer", "webinar", false, "edge"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			routes := &placementRoutes{}
			p := Placement{RoutePlanner: routes, Keys: map[string]LiveKitKey{
				"origin": {"origin-key", []byte("origin secret")}, "edge": {"edge-key", []byte("edge secret")},
			}}
			conn, err := p.Join(context.Background(), "meeting", "user", tc.speaker, tc.mode)
			if err != nil {
				t.Fatal(err)
			}
			if conn.NodeID != tc.wantNode || conn.CanPublish != tc.speaker {
				t.Fatal("conference routing changed the user's publishing role")
			}
			key := p.Keys[tc.wantNode]
			token, err := jwt.Parse(conn.Token, func(*jwt.Token) (any, error) { return key.Secret, nil },
				jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer(key.APIKey), jwt.WithSubject("user"))
			if err != nil {
				t.Fatal("connection JWT was not signed by selected SFU")
			}
			video := token.Claims.(jwt.MapClaims)["video"].(map[string]any)
			if video["canPublish"] != tc.speaker || video["canSubscribe"] != true || video["canPublishData"] != false {
				t.Fatal("ordinary participant received unsafe grants")
			}
		})
	}
}
