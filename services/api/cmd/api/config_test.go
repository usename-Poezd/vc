package main

import (
	"strings"
	"testing"
)

func configureTestNodes(t *testing.T) {
	t.Helper()
	t.Setenv("LIVEKIT_NODES", "origin-1:origin:ORIGIN,edge-1:edge:EDGE")
	t.Setenv("API_JWT_SECRET", strings.Repeat("a", 32))
	t.Setenv("ORIGIN_LIVEKIT_API_KEY", "origin-key")
	t.Setenv("ORIGIN_LIVEKIT_API_SECRET", strings.Repeat("o", 32))
	t.Setenv("EDGE_LIVEKIT_API_KEY", "edge-key")
	t.Setenv("EDGE_LIVEKIT_API_SECRET", strings.Repeat("e", 32))
	t.Setenv("ORIGIN_BRIDGE_WS_URL", "")
	t.Setenv("EDGE_BRIDGE_WS_URL", "")
}

func TestBridgeURLOverridesAreOptionalAndPerNode(t *testing.T) {
	configureTestNodes(t)
	_, _, urls, err := nodes()
	if err != nil || len(urls) != 0 {
		t.Fatal("optional overrides are required")
	}
	t.Setenv("EDGE_BRIDGE_WS_URL", "ws://livekit-edge:7880")
	t.Setenv("ORIGIN_BRIDGE_WS_URL", "wss://origin.example.test")
	roles, keys, urls, err := nodes()
	if err != nil || urls["edge-1"] != "ws://livekit-edge:7880" || urls["origin-1"] != "wss://origin.example.test" || roles["edge-1"] != "edge" || keys["origin-1"].APIKey != "origin-key" {
		t.Fatal("per-node bridge URLs changed node roles or keys")
	}
}

func TestBridgeURLOverrideRejectsCredentialsQueryAndInvalidProtocol(t *testing.T) {
	for _, address := range []string{
		"https://edge.example.test", "ws:///missing-host", "ws://user:password@edge.example.test",
		"wss://edge.example.test/#fragment", "wss://edge.example.test/?token=secret", "ws://edge.example.test?",
	} {
		t.Run(address, func(t *testing.T) {
			configureTestNodes(t)
			t.Setenv("EDGE_BRIDGE_WS_URL", address)
			if _, _, _, err := nodes(); err == nil {
				t.Fatal("unsafe bridge URL was accepted")
			}
		})
	}
}
