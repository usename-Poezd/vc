package control

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const edgeURL = "ws://livekit-edge:7980"

func startCommand(t *testing.T, now time.Time) command {
	t.Helper()
	c := command{identity: identity{1, "lecture", "edge-1", 1, "4c18c2d0-03d2-48c6-961c-a3508a460401"}, Operation: "start", Issued: now, Expires: now.Add(time.Minute), Parent: "origin-1"}
	conn := func(url string) *connection {
		grants := jwt.MapClaims{"roomJoin": true, "room": c.Meeting, "canPublish": true, "canSubscribe": true, "canPublishData": false, "hidden": false}
		grants["canUpdateOwnMetadata"] = false
		claims := jwt.MapClaims{"sub": "bridge:edge-1", "video": grants, "nbf": now.Unix(), "exp": c.Expires.Unix(),
			"attributes": jwt.MapClaims{"vks_root_id": c.Parent, "vks_root_started_at": "1767268800", "vks_bridge_command": c.ID}}
		token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte("test key"))
		if err != nil {
			t.Fatal(err)
		}
		return &connection{URL: url, Room: c.Meeting, Token: token}
	}
	c.Upstream, c.Edge = conn("wss://origin.example"), conn(edgeURL)
	return c
}

func TestBothConnectionsRequireVisibleBidirectionalMediaGrants(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	for _, side := range []string{"origin", "edge"} {
		t.Run(side, func(t *testing.T) {
			for _, tc := range []struct {
				name  string
				edit  func(jwt.MapClaims, map[string]any)
				valid bool
			}{
				{"bidirectional", func(jwt.MapClaims, map[string]any) {}, true},
				{"hidden omitted", func(_ jwt.MapClaims, grants map[string]any) { delete(grants, "hidden") }, true},
				{"subscribe only", func(_ jwt.MapClaims, grants map[string]any) { grants["canPublish"] = false }, false},
				{"publish only", func(_ jwt.MapClaims, grants map[string]any) { grants["canSubscribe"] = false }, false},
				{"hidden", func(_ jwt.MapClaims, grants map[string]any) { grants["hidden"] = true }, false},
				{"hidden null", func(_ jwt.MapClaims, grants map[string]any) { grants["hidden"] = nil }, false},
				{"data publisher", func(_ jwt.MapClaims, grants map[string]any) { grants["canPublishData"] = true }, false},
				{"mutable binding", func(_ jwt.MapClaims, grants map[string]any) { grants["canUpdateOwnMetadata"] = true }, false},
				{"missing binding", func(claims jwt.MapClaims, _ map[string]any) { delete(claims, "attributes") }, false},
				{"wrong root", func(claims jwt.MapClaims, _ map[string]any) {
					claims["attributes"].(map[string]any)["vks_root_id"] = "other"
				}, false},
				{"mismatched Root process", func(claims jwt.MapClaims, _ map[string]any) {
					claims["attributes"].(map[string]any)["vks_root_started_at"] = "1767268800.125"
				}, false},
				{"obsolete origin claim", func(claims jwt.MapClaims, _ map[string]any) {
					attrs := claims["attributes"].(map[string]any)
					attrs["vks_origin_id"] = attrs["vks_root_id"]
					delete(attrs, "vks_root_id")
				}, false},
				{"user session binding", func(claims jwt.MapClaims, _ map[string]any) {
					claims["attributes"].(map[string]any)["vks_session_id"] = "user-session"
				}, false},
				{"user bridge binding", func(claims jwt.MapClaims, _ map[string]any) {
					claims["attributes"].(map[string]any)["vks_bridge_session"] = "user-pair"
				}, false},
				{"restricted media sources", func(_ jwt.MapClaims, grants map[string]any) { grants["canPublishSources"] = []string{"microphone"} }, false},
				{"wrong bridge", func(claims jwt.MapClaims, _ map[string]any) { claims["sub"] = "bridge:edge-2" }, false},
				{"user identity", func(claims jwt.MapClaims, _ map[string]any) { claims["sub"] = "speaker" }, false},
			} {
				t.Run(tc.name, func(t *testing.T) {
					c := startCommand(t, now)
					conn := c.Upstream
					if side == "edge" {
						conn = c.Edge
					}
					claims := jwt.MapClaims{}
					if _, _, err := jwt.NewParser().ParseUnverified(conn.Token, claims); err != nil {
						t.Fatal(err)
					}
					tc.edit(claims, claims["video"].(map[string]any))
					var err error
					conn.Token, err = jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte("test key"))
					if err != nil {
						t.Fatal(err)
					}
					data, err := json.Marshal(c)
					if err != nil {
						t.Fatal(err)
					}
					if _, ok := parse(data, "edge-1", edgeURL, now); ok != tc.valid {
						t.Fatalf("accepted: %v, want %v", ok, tc.valid)
					}
				})
			}
		})
	}
}

func TestBothConnectionsRequireCanonicalRootProcessEpoch(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	for _, side := range []string{"origin", "edge"} {
		for _, tc := range []struct {
			name  string
			epoch any
			valid bool
		}{
			{"integer", "1767268800", true},
			{"fractional", "1767268800.125", true},
			{"missing", nil, false},
			{"numeric", 1767268800, false},
			{"zero", "0", false},
			{"negative", "-1", false},
			{"nan", "NaN", false},
			{"infinity", "+Inf", false},
			{"exponent", "1e9", false},
			{"redundant zeros", "1767268800.0", false},
		} {
			t.Run(side+"/"+tc.name, func(t *testing.T) {
				c := startCommand(t, now)
				conn := c.Upstream
				if side == "edge" {
					conn = c.Edge
				}
				claims := jwt.MapClaims{}
				if _, _, err := jwt.NewParser().ParseUnverified(conn.Token, claims); err != nil {
					t.Fatal(err)
				}
				attrs := claims["attributes"].(map[string]any)
				if tc.epoch == nil {
					delete(attrs, "vks_root_started_at")
				} else {
					attrs["vks_root_started_at"] = tc.epoch
				}
				var err error
				conn.Token, err = jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte("test key"))
				if err != nil {
					t.Fatal(err)
				}
				if got := c.permits(conn, now); got != tc.valid {
					t.Fatalf("root process epoch accepted = %v, want %v", got, tc.valid)
				}
			})
		}
	}
}

func TestCommandScopeAndLifetime(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name  string
		edit  func(*command)
		valid bool
	}{
		{"start", func(*command) {}, true},
		{"stop", func(c *command) { c.Operation = "stop"; c.Upstream = nil; c.Edge = nil; c.Parent = "" }, true},
		{"stop with credentials", func(c *command) { c.Operation = "stop" }, false},
		{"other Edge", func(c *command) { c.Node = "edge-2" }, false},
		{"wrong target", func(c *command) { c.Edge.URL = "ws://other:7980" }, false},
		{"loop", func(c *command) { c.Parent = c.Node }, false},
		{"other origin", func(c *command) { c.Parent = "origin-2" }, false},
		{"other command", func(c *command) { c.ID = "4c18c2d0-03d2-48c6-961c-a3508a460402" }, false},
		{"wrong room", func(c *command) { c.Upstream.Room = "another" }, false},
		{"wrong token room", func(c *command) { c.Meeting = "other"; c.Upstream.Room = "other"; c.Edge.Room = "other" }, false},
		{"future", func(c *command) { c.Issued = now.Add(time.Second) }, false},
		{"expired", func(c *command) { c.Issued = now.Add(-time.Minute); c.Expires = now }, false},
		{"outlives JWT", func(c *command) { c.Expires = c.Expires.Add(time.Nanosecond) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := startCommand(t, now)
			tc.edit(&c)
			data, err := json.Marshal(c)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := parse(data, "edge-1", edgeURL, now); ok != tc.valid {
				t.Fatalf("accepted: %v", ok)
			}
		})
	}
	data, _ := json.Marshal(startCommand(t, now))
	for _, malformed := range []string{string(data) + "{}", strings.Replace(string(data), `"node_id":`, `"node_id":"other","node_id":`, 1), strings.Replace(string(data), `"token":`, `"Token":"other","token":`, 1)} {
		if _, ok := parse([]byte(malformed), "edge-1", edgeURL, now); ok {
			t.Fatal("accepted ambiguous command")
		}
	}
}
