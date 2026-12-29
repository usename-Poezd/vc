package tokens

import (
	"context"
	"testing"

	"dipl/api/internal/meetings"
	"dipl/api/internal/routing"

	"github.com/golang-jwt/jwt/v5"
)

type placementRoutes struct {
	RoutePlanner
}

func (r *placementRoutes) Select(_ context.Context, _ string) (routing.Node, error) {
	return routing.Node{ID: "edge", RootID: "origin", RootStartedAt: 1700000000.125, BridgeSession: "cmd:instance"}, nil
}

func TestJoinUsesEdgeWithAdmissionBoundToken(t *testing.T) {
	routes := &placementRoutes{}
	p := Placement{RoutePlanner: routes, PublicURL: "https://api.example.test", Keys: map[string]LiveKitKey{
		"origin": {"origin-key", []byte("origin secret")}, "edge": {"edge-key", []byte("edge secret")},
	}}
	conn, err := p.Join(context.Background(), "meeting", "user", "join_123", meetings.JoinIdentity{Name: "User", DefaultMicrophone: true})
	if err != nil {
		t.Fatal(err)
	}
	if conn.NodeID != "edge" || conn.AudioMode != "native" || conn.WSURL != "wss://api.example.test/signal/edge" || conn.RootID != "origin" || conn.RootStartedAt != 1700000000.125 || conn.BridgeSession != "cmd:instance" {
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
	if attributes["vks_bridge_session"] != "cmd:instance" || attributes["vks_session_id"] != "join_123" || attributes["vks_root_id"] != "origin" || attributes["vks_root_started_at"] != "1700000000.125" || attributes["vks_default_microphone"] != "true" || attributes["vks_is_host"] != "false" || claims["name"] != "User" {
		t.Fatal("JWT lost its session binding")
	}
}
