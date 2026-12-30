package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"

	"github.com/golang-jwt/jwt/v5"

	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/livekit-server/pkg/rtc"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/protocol/livekit"
)

func normalizedBridgeClaim(network string) routing.BridgeClaim {
	switch network {
	case "local", "internal", "external":
		return routing.BridgeClaim{Network: network}
	default:
		return routing.BridgeClaim{Network: "external", Fallback: true}
	}
}

// Only the middleware calls this, after verifying the same compact JWT.
func verifiedBridgeClaim(identity, raw string) routing.BridgeClaim {
	if !rtc.IsBridgeIdentity(identity) {
		return routing.BridgeClaim{}
	}
	_, rest, _ := strings.Cut(raw, ".")
	payload, _, ok := strings.Cut(rest, ".")
	var claims map[string]json.RawMessage
	var network string
	if data, err := base64.RawURLEncoding.DecodeString(payload); ok && err == nil &&
		json.Unmarshal(data, &claims) == nil && json.Unmarshal(claims["vks_network"], &network) == nil {
		return normalizedBridgeClaim(network)
	}
	return normalizedBridgeClaim("")
}

func bridgeClaimFromContext(ctx context.Context) *routing.BridgeClaim {
	v, ok := ctx.Value(grantsKey{}).(*grantsValue)
	if !ok || v.bridge.Network == "" {
		return nil
	}
	return &v.bridge
}

func bridgeForJoin(identity livekit.ParticipantIdentity, claim *routing.BridgeClaim) routing.BridgeClaim {
	if !rtc.IsBridgeIdentity(string(identity)) {
		return routing.BridgeClaim{}
	}
	if claim == nil || claim.Fallback {
		return normalizedBridgeClaim("")
	}
	return normalizedBridgeClaim(claim.Network)
}

func participantBridgeNetwork(p types.LocalParticipant) string {
	if b, ok := p.(interface{ BridgeNetwork() string }); ok {
		return b.BridgeNetwork()
	}
	return ""
}

// raw is the server's newly minted token, never the client's bearer token.
func signBridgeRefresh(raw, network, secret string) (string, error) {
	claims := jwt.MapClaims{}
	if _, _, err := jwt.NewParser(jwt.WithJSONNumber()).ParseUnverified(raw, claims); err != nil {
		return "", err
	}
	claims["vks_network"] = network
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(secret))
}
