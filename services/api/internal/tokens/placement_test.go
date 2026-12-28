package tokens

import (
	"context"
	"testing"

	"dipl/api/internal/routing"

	"github.com/golang-jwt/jwt/v5"
)

type placementRoutes struct {
	RoutePlanner
}

func (r *placementRoutes) Select(_ context.Context, _ string) (routing.Node, error) {
	return routing.Node{ID: "edge", URL: "ws://edge", BridgeSession: "cmd:instance"}, nil
}

func TestJoinUsesEdgeWithAdmissionBoundToken(t *testing.T) {
	routes := &placementRoutes{}
	p := Placement{RoutePlanner: routes, Keys: map[string]LiveKitKey{
		"origin": {"origin-key", []byte("origin secret")}, "edge": {"edge-key", []byte("edge secret")},
	}}
	conn, err := p.Join(context.Background(), "meeting", "user", "join_123")
	if err != nil {
		t.Fatal(err)
	}
	if conn.NodeID != "edge" || conn.AudioMode != "native" {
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
	if attributes["vks_bridge_session"] != "cmd:instance" || attributes["vks_join_id"] != "join_123" {
		t.Fatal("JWT lost its session binding")
	}
}
