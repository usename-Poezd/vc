package tokens

import (
	"context"
	"math"
	"testing"
	"time"

	"dipl/api/internal/meetings"
	"dipl/api/internal/routing"
	"github.com/golang-jwt/jwt/v5"
)

func humanMap() jwt.MapClaims {
	return jwt.MapClaims{
		"iss": "mr-key", "sub": "user", "name": "User", "nbf": time.Now().Add(-time.Second).Unix(), "exp": time.Now().Add(time.Minute).Unix(),
		"attributes": map[string]any{"vks_session_id": "session", "vks_root_id": "root", "vks_root_started_at": "1700000000.125", "vks_is_host": "false", "vks_default_microphone": "true", "vks_default_camera": "false", "vks_default_screen": "false"},
		"video":      map[string]any{"room": "meeting", "roomJoin": true, "canSubscribe": true, "canPublish": false, "canPublishData": false, "canUpdateOwnMetadata": false},
	}
}
func TestVerifyHumanFailsClosed(t *testing.T) {
	key := LiveKitKey{"mr-key", []byte("signing secret")}
	for _, tc := range []struct {
		name   string
		change func(jwt.MapClaims)
		valid  bool
	}{
		{"ordinary", func(jwt.MapClaims) {}, true},
		{"standard refresh", func(c jwt.MapClaims) { c["kind"] = "standard" }, true},
		{"wrong resource key", func(c jwt.MapClaims) { c["iss"] = "other" }, false},
		{"expired", func(c jwt.MapClaims) { c["exp"] = 1 }, false},
		{"missing expiry", func(c jwt.MapClaims) { delete(c, "exp") }, false},
		{"future", func(c jwt.MapClaims) { c["nbf"] = time.Now().Add(time.Hour).Unix() }, false},
		{"bridge identity", func(c jwt.MapClaims) { c["sub"] = "bridge:mr" }, false},
		{"recorder identity", func(c jwt.MapClaims) { c["sub"] = "recorder:job" }, false},
		{"nonhuman kind", func(c jwt.MapClaims) { c["kind"] = "agent" }, false},
		{"invalid room", func(c jwt.MapClaims) { c["video"].(map[string]any)["room"] = "*" }, false},
		{"room admin", func(c jwt.MapClaims) { c["video"].(map[string]any)["roomAdmin"] = true }, false},
		{"publish", func(c jwt.MapClaims) { c["video"].(map[string]any)["canPublish"] = true }, false},
		{"publish sources override", func(c jwt.MapClaims) { c["video"].(map[string]any)["canPublishSources"] = []string{"microphone"} }, false},
		{"data", func(c jwt.MapClaims) { c["video"].(map[string]any)["canPublishData"] = true }, false},
		{"metadata", func(c jwt.MapClaims) { c["video"].(map[string]any)["canUpdateOwnMetadata"] = true }, false},
		{"implicit publication", func(c jwt.MapClaims) { delete(c["video"].(map[string]any), "canPublish") }, false},
		{"implicit data", func(c jwt.MapClaims) { delete(c["video"].(map[string]any), "canPublishData") }, false},
		{"missing session", func(c jwt.MapClaims) { delete(c["attributes"].(map[string]any), "vks_session_id") }, false},
		{"missing root", func(c jwt.MapClaims) { delete(c["attributes"].(map[string]any), "vks_root_id") }, false},
		{"missing root epoch", func(c jwt.MapClaims) { delete(c["attributes"].(map[string]any), "vks_root_started_at") }, false},
		{"NaN root epoch", func(c jwt.MapClaims) { c["attributes"].(map[string]any)["vks_root_started_at"] = "NaN" }, false},
		{"infinite root epoch", func(c jwt.MapClaims) { c["attributes"].(map[string]any)["vks_root_started_at"] = "+Inf" }, false},
		{"zero root epoch", func(c jwt.MapClaims) { c["attributes"].(map[string]any)["vks_root_started_at"] = "0" }, false},
		{"negative root epoch", func(c jwt.MapClaims) { c["attributes"].(map[string]any)["vks_root_started_at"] = "-1" }, false},
		{"nonnumeric root epoch", func(c jwt.MapClaims) { c["attributes"].(map[string]any)["vks_root_started_at"] = "old" }, false},
		{"noncanonical root epoch", func(c jwt.MapClaims) { c["attributes"].(map[string]any)["vks_root_started_at"] = "1700000000.1250" }, false},
		{"invalid bridge pair", func(c jwt.MapClaims) { c["attributes"].(map[string]any)["vks_bridge_session"] = "cmd:instance:extra" }, false},
		{"valid bridge pair", func(c jwt.MapClaims) { c["attributes"].(map[string]any)["vks_bridge_session"] = "cmd:instance" }, true},
		{"unsigned defaults", func(c jwt.MapClaims) { delete(c["attributes"].(map[string]any), "vks_default_microphone") }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := humanMap()
			tc.change(c)
			raw, err := jwt.NewWithClaims(jwt.SigningMethodHS256, c).SignedString(key.Secret)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = key.VerifyHuman(raw); (err == nil) != tc.valid {
				t.Fatalf("valid=%v error=%v", tc.valid, err)
			}
		})
	}
	c := humanMap()
	raw, err := jwt.NewWithClaims(jwt.SigningMethodHS512, c).SignedString(key.Secret)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = key.VerifyHuman(raw); err == nil {
		t.Fatal("accepted different algorithm")
	}
	raw, err = jwt.NewWithClaims(jwt.SigningMethodHS256, c).SignedString([]byte("wrong secret"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = key.VerifyHuman(raw); err == nil {
		t.Fatal("accepted wrong signature")
	}
}

func TestRefreshRetainsSignedAdmission(t *testing.T) {
	key := LiveKitKey{"mr-key", []byte("secret")}
	verify := func(c jwt.MapClaims) HumanClaims {
		t.Helper()
		raw, err := jwt.NewWithClaims(jwt.SigningMethodHS256, c).SignedString(key.Secret)
		if err != nil {
			t.Fatal(err)
		}
		v, err := key.VerifyHuman(raw)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	original := verify(humanMap())
	for _, field := range []string{"vks_session_id", "vks_root_id", "vks_root_started_at", "vks_bridge_session", "vks_is_host", "vks_default_microphone", "vks_default_camera", "vks_default_screen", "sub", "name", "room", "expiry"} {
		t.Run(field, func(t *testing.T) {
			c := humanMap()
			switch field {
			case "sub", "name":
				c[field] = "other"
			case "room":
				c["video"].(map[string]any)["room"] = "other"
			case "expiry":
				c["exp"] = time.Now().Add(time.Hour).Unix()
			case "vks_root_started_at":
				c["attributes"].(map[string]any)[field] = "1700000000.25"
			default:
				a := c["attributes"].(map[string]any)
				if field == "vks_bridge_session" {
					a[field] = "cmd:instance"
				} else if field == "vks_session_id" || field == "vks_root_id" {
					a[field] = "other"
				} else if a[field] == "true" {
					a[field] = "false"
				} else {
					a[field] = "true"
				}
			}
			if original.SameAdmission(verify(c)) != (field == "expiry") {
				t.Fatal("refresh changed signed admission")
			}
		})
	}
}

func TestIssuanceRequiresRootProcessEpoch(t *testing.T) {
	key := LiveKitKey{"mr-key", []byte("secret")}
	for _, epoch := range []float64{0, -1, math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, err := key.BridgeToken("meeting", "edge", "root", "command", epoch, time.Now()); err == nil {
			t.Fatal("bridge received invalid Root process epoch")
		}
		if _, err := key.connection(routing.Node{ID: "mr", RootID: "root", RootStartedAt: epoch}, "meeting", "user", "session", meetings.JoinIdentity{}); err == nil {
			t.Fatal("human received invalid Root process epoch")
		}
	}
	for _, epoch := range []float64{1700000000.125, math.Nextafter(1700000000.125, math.Inf(1))} {
		connection, err := key.connection(routing.Node{ID: "mr", RootID: "root", RootStartedAt: epoch}, "meeting", "user", "session", meetings.JoinIdentity{})
		if err != nil {
			t.Fatal(err)
		}
		claims, err := key.VerifyHuman(connection.Token)
		if err != nil || claims.RootStartedAt() != epoch || connection.RootStartedAt != epoch {
			t.Fatalf("Root epoch lost precision: %.17g %v", claims.RootStartedAt(), err)
		}
	}
}

func TestPlacementRejectsUntrustedPublicURL(t *testing.T) {
	for _, raw := range []string{"", "//api.example", "https://user:pass@api.example", "https://api.example/prefix", "https://api.example?token=secret", "https://api.example?", "https://api.example#fragment", "wss://api.example", "file:///tmp/api"} {
		t.Run(raw, func(t *testing.T) {
			p := Placement{RoutePlanner: &placementRoutes{}, PublicURL: raw, Keys: map[string]LiveKitKey{"edge": {"mr-key", []byte("secret")}}}
			if _, err := p.Join(context.Background(), "meeting", "user", "session", meetings.JoinIdentity{}); err == nil {
				t.Fatal("accepted non-origin public URL")
			}
		})
	}
}
