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
}

func (r *placementRoutes) Select(_ context.Context, _ string) (routing.Node, error) {
	return routing.Node{ID: "edge", URL: "ws://edge"}, nil
}

func TestJoinUsesEdgeWithClosedSessionBoundGrants(t *testing.T) {
	routes := &placementRoutes{}
	p := Placement{RoutePlanner: routes, Keys: map[string]LiveKitKey{
		"origin": {"origin-key", []byte("origin secret")}, "edge": {"edge-key", []byte("edge secret")},
	}}
	conn, err := p.Join(context.Background(), "meeting", "user", "join_123")
	if err != nil {
		t.Fatal(err)
	}
	if conn.NodeID != "edge" {
		t.Fatal("participant did not use the shared route")
	}
	key := p.Keys["edge"]
	token, err := jwt.Parse(conn.Token, func(*jwt.Token) (any, error) { return key.Secret, nil },
		jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer(key.APIKey), jwt.WithSubject("user"))
	if err != nil {
		t.Fatal("connection JWT was not signed by selected SFU")
	}
	claims := token.Claims.(jwt.MapClaims)
	video := claims["video"].(map[string]any)
	if video["canPublish"] != false || video["canSubscribe"] != true || video["canPublishData"] != false || video["canUpdateOwnMetadata"] != false {
		t.Fatal("ordinary participant received unsafe grants")
	}
	attributes := claims["attributes"].(map[string]any)
	if len(attributes) != 1 || attributes["vks_join_id"] != "join_123" {
		t.Fatal("JWT lost its session binding")
	}
}
