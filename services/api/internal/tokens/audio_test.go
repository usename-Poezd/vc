package tokens

import (
	"context"
	"testing"
	"time"

	"dipl/api/internal/routing"

	"github.com/golang-jwt/jwt/v5"
	"github.com/nats-io/nats.go"
)

type audioBroker struct {
	connected  bool
	requestErr error
	reply      []byte
	deadline   time.Time
	subject    string
	data       []byte
}

func (b *audioBroker) IsConnected() bool { return b.connected }
func (b *audioBroker) RequestWithContext(ctx context.Context, subject string, data []byte) (*nats.Msg, error) {
	b.subject, b.data = subject, data
	b.deadline, _ = ctx.Deadline()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.requestErr != nil {
		return nil, b.requestErr
	}
	return &nats.Msg{Data: b.reply}, nil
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
