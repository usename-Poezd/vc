package service

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/auth/authfakes"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/livekit-server/pkg/config"
	"github.com/livekit/livekit-server/pkg/routing"
)

const (
	vcAuthAPIKey = "APIvcbridgeauth"
	vcAuthSecret = "vc-bridge-auth-test-secret-at-least-32-bytes"
	vcAuthRoom   = "vc-bridge-auth-room"
)

type vcAuthRoomAllocator struct{ RoomAllocator }

func (vcAuthRoomAllocator) ValidateCreateRoom(context.Context, livekit.RoomName) error { return nil }

func vcAuthClaims(identity string) jwt.MapClaims {
	now := time.Now().Truncate(time.Second)
	return jwt.MapClaims{
		"iss":        vcAuthAPIKey,
		"sub":        identity,
		"nbf":        now.Add(-10 * time.Minute).Unix(),
		"exp":        now.Add(time.Hour).Unix(),
		"name":       "bridge:display-name",
		"metadata":   `{"vks_network":"local"}`,
		"attributes": map[string]string{"vks_network": "local", "role": "bridge"},
		"video": map[string]any{
			"room":                 vcAuthRoom,
			"roomJoin":             true,
			"canPublish":           true,
			"canSubscribe":         false,
			"canUpdateOwnMetadata": true,
		},
	}
}

func vcAuthSign(t *testing.T, claims jwt.MapClaims, secret string) string {
	t.Helper()
	raw, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(secret))
	require.NoError(t, err)
	return raw
}

func vcAuthMiddleware(store TokenRevocationStore) *APIKeyAuthMiddleware {
	provider := &authfakes.FakeKeyProvider{}
	provider.GetSecretStub = func(key string) string {
		if key == vcAuthAPIKey {
			return vcAuthSecret
		}
		return ""
	}
	return NewAPIKeyAuthMiddleware(provider, store)
}

func vcAuthAuthorize(req *http.Request, raw, transport string) {
	if transport == "query" {
		query := req.URL.Query()
		query.Set("access_token", raw)
		req.URL.RawQuery = query.Encode()
	} else {
		SetAuthorizationToken(req, raw)
	}
}

func TestVCBridgeAuthSignedClaims(t *testing.T) {
	cases := []struct {
		name     string
		identity string
		present  bool
		value    any
		want     *routing.BridgeClaim
	}{
		{"local", "bridge:mr2", true, "local", &routing.BridgeClaim{Network: "local"}},
		{"internal", "bridge:mr2", true, "internal", &routing.BridgeClaim{Network: "internal"}},
		{"external", "bridge:mr2", true, "external", &routing.BridgeClaim{Network: "external"}},
		{"missing", "bridge:mr2", false, nil, &routing.BridgeClaim{Network: "external", Fallback: true}},
		{"empty", "bridge:mr2", true, "", &routing.BridgeClaim{Network: "external", Fallback: true}},
		{"null", "bridge:mr2", true, nil, &routing.BridgeClaim{Network: "external", Fallback: true}},
		{"number", "bridge:mr2", true, 1, &routing.BridgeClaim{Network: "external", Fallback: true}},
		{"boolean", "bridge:mr2", true, true, &routing.BridgeClaim{Network: "external", Fallback: true}},
		{"object", "bridge:mr2", true, map[string]string{"network": "local"}, &routing.BridgeClaim{Network: "external", Fallback: true}},
		{"array", "bridge:mr2", true, []string{"local"}, &routing.BridgeClaim{Network: "external", Fallback: true}},
		{"uppercase", "bridge:mr2", true, "LOCAL", &routing.BridgeClaim{Network: "external", Fallback: true}},
		{"leading-space", "bridge:mr2", true, " local", &routing.BridgeClaim{Network: "external", Fallback: true}},
		{"trailing-space", "bridge:mr2", true, "local ", &routing.BridgeClaim{Network: "external", Fallback: true}},
		{"unknown", "bridge:mr2", true, "internet", &routing.BridgeClaim{Network: "external", Fallback: true}},
		{"max-suffix", "bridge:" + strings.Repeat("a", 128), true, "internal", &routing.BridgeClaim{Network: "internal"}},
		{"allowed-characters", "bridge:aZ09_-", true, "local", &routing.BridgeClaim{Network: "local"}},
		{"ordinary", "alice", true, "local", nil},
		{"ordinary-missing", "alice", false, nil, nil},
		{"ordinary-invalid", "alice", true, map[string]string{"network": "local"}, nil},
		{"empty-suffix", "bridge:", true, "local", nil},
		{"colon-suffix", "bridge:a:b", true, "local", nil},
		{"too-long-suffix", "bridge:" + strings.Repeat("a", 129), true, "local", nil},
		{"unicode-suffix", "bridge:мr2", true, "local", nil},
		{"space-suffix", "bridge:mr 2", true, "local", nil},
		{"wrong-case-prefix", "Bridge:mr2", true, "local", nil},
		{"lookalike-prefix", "xbridge:mr2", true, "local", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, transport := range []string{"header", "query"} {
				t.Run(transport, func(t *testing.T) {
					claims := vcAuthClaims(tc.identity)
					if tc.present {
						claims["vks_network"] = tc.value
					}
					raw := vcAuthSign(t, claims, vcAuthSecret)
					req := httptest.NewRequest(http.MethodGet, "/rtc", nil)
					vcAuthAuthorize(req, raw, transport)
					w := httptest.NewRecorder()
					called := false
					vcAuthMiddleware(nil).ServeHTTP(w, req, func(w http.ResponseWriter, req *http.Request) {
						called = true
						grants := GetGrants(req.Context())
						require.NotNil(t, grants)
						require.Equal(t, tc.identity, grants.Identity)
						require.Equal(t, "bridge:display-name", grants.Name)
						require.Equal(t, `{"vks_network":"local"}`, grants.Metadata)
						require.Equal(t, "local", grants.Attributes["vks_network"])
						require.Equal(t, vcAuthAPIKey, GetAPIKey(req.Context()))
						require.Equal(t, claims["exp"], GetTokenExpiresAt(req.Context()).Unix())
						require.Equal(t, tc.want, bridgeClaimFromContext(req.Context()))
						w.WriteHeader(http.StatusNoContent)
					})
					require.True(t, called)
					require.Equal(t, http.StatusNoContent, w.Code)
				})
			}
		})
	}
}

func TestVCBridgeAuthLegacyIdentityAndExactKey(t *testing.T) {
	for _, identity := range []string{"bridge:mr2", "alice"} {
		t.Run(identity, func(t *testing.T) {
			claims := vcAuthClaims(identity)
			delete(claims, "sub")
			claims["jti"] = identity
			claims["vks_network"] = "internal"
			req := httptest.NewRequest(http.MethodGet, "/rtc", nil)
			vcAuthAuthorize(req, vcAuthSign(t, claims, vcAuthSecret), "header")
			w := httptest.NewRecorder()
			called := false
			vcAuthMiddleware(nil).ServeHTTP(w, req, func(w http.ResponseWriter, req *http.Request) {
				called = true
				require.Equal(t, identity, GetGrants(req.Context()).Identity)
				if identity == "bridge:mr2" {
					require.Equal(t, &routing.BridgeClaim{Network: "internal"}, bridgeClaimFromContext(req.Context()))
				} else {
					require.Nil(t, bridgeClaimFromContext(req.Context()))
				}
			})
			require.True(t, called)
			require.Equal(t, http.StatusOK, w.Code)
		})
	}
	for _, key := range []string{"VKS_NETWORK", "vks_Network", "vks_network "} {
		t.Run(key, func(t *testing.T) {
			claims := vcAuthClaims("bridge:mr2")
			claims[key] = "local"
			req := httptest.NewRequest(http.MethodGet, "/rtc?vks_network=local", nil)
			vcAuthAuthorize(req, vcAuthSign(t, claims, vcAuthSecret), "header")
			called := false
			vcAuthMiddleware(nil).ServeHTTP(httptest.NewRecorder(), req, func(w http.ResponseWriter, req *http.Request) {
				called = true
				require.Equal(t, &routing.BridgeClaim{Network: "external", Fallback: true}, bridgeClaimFromContext(req.Context()))
			})
			require.True(t, called)
		})
	}
}

func TestVCBridgeAuthRejectsUnverifiedTokens(t *testing.T) {
	store := NewLocalStore()
	require.NoError(t, store.RevokeRoomParticipant(context.Background(), vcAuthRoom, "bridge:mr2", time.Now(), time.Hour))
	cases := []struct {
		name   string
		mutate func(jwt.MapClaims)
		secret string
		store  TokenRevocationStore
		legacy bool
	}{
		{name: "wrong-signature", secret: "a-different-signing-secret-with-32-bytes"},
		{name: "expired", mutate: func(c jwt.MapClaims) { c["exp"] = time.Now().Add(-10 * time.Minute).Unix() }},
		{name: "not-yet-valid", mutate: func(c jwt.MapClaims) { c["nbf"] = time.Now().Add(10 * time.Minute).Unix() }},
		{name: "unknown-key", mutate: func(c jwt.MapClaims) { c["iss"] = "APIunknown" }},
		{name: "revoked", store: store},
		{name: "revoked-legacy-identity", store: store, legacy: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			claims := vcAuthClaims("bridge:mr2")
			claims["vks_network"] = "local"
			if tc.legacy {
				delete(claims, "sub")
				claims["jti"] = "bridge:mr2"
			}
			if tc.mutate != nil {
				tc.mutate(claims)
			}
			secret := tc.secret
			if secret == "" {
				secret = vcAuthSecret
			}
			for _, transport := range []string{"header", "query"} {
				req := httptest.NewRequest(http.MethodGet, "/rtc", nil)
				vcAuthAuthorize(req, vcAuthSign(t, claims, secret), transport)
				w := httptest.NewRecorder()
				called := false
				vcAuthMiddleware(tc.store).ServeHTTP(w, req, func(http.ResponseWriter, *http.Request) { called = true })
				require.False(t, called, transport)
				require.Equal(t, http.StatusUnauthorized, w.Code, transport)
			}
		})
	}
	for _, raw := range []string{"not-a-jwt", "e30.@@.invalid", ""} {
		req := httptest.NewRequest(http.MethodGet, "/rtc", nil)
		w := httptest.NewRecorder()
		if raw != "" {
			SetAuthorizationToken(req, raw)
		} else {
			req.Header.Set("Authorization", "Basic not-a-bearer-token")
		}
		called := false
		vcAuthMiddleware(nil).ServeHTTP(w, req, func(http.ResponseWriter, *http.Request) { called = true })
		require.False(t, called)
		require.Equal(t, http.StatusUnauthorized, w.Code)
	}
}

func TestVCBridgeAuthMissingContextAndMalformedPayload(t *testing.T) {
	require.Nil(t, bridgeClaimFromContext(context.Background()))
	require.Nil(t, bridgeClaimFromContext(WithGrants(context.Background(), &auth.ClaimGrants{Identity: "bridge:mr2"}, vcAuthAPIKey)))
	for _, raw := range []string{
		"missing-separators",
		"e30.@@.signature",
		"e30." + base64.RawURLEncoding.EncodeToString([]byte(`{"vks_network":`)) + ".signature",
		"e30." + base64.RawURLEncoding.EncodeToString([]byte(`["local"]`)) + ".signature",
	} {
		require.Equal(t, routing.BridgeClaim{Network: "external", Fallback: true}, verifiedBridgeClaim("bridge:mr2", raw))
		require.Equal(t, routing.BridgeClaim{}, verifiedBridgeClaim("alice", raw))
	}
	called := false
	vcAuthMiddleware(nil).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/rtc?vks_network=local", nil), func(w http.ResponseWriter, req *http.Request) {
		called = true
		require.Nil(t, GetGrants(req.Context()))
		require.Nil(t, bridgeClaimFromContext(req.Context()))
	})
	require.True(t, called)
}

func vcAuthWrappedJoin(t *testing.T, compressed bool) string {
	t.Helper()
	join, err := proto.Marshal(&livekit.JoinRequest{
		Metadata:              `{"vks_network":"local"}`,
		ParticipantAttributes: map[string]string{"vks_network": "local", "role": "bridge"},
	})
	require.NoError(t, err)
	wrapped := &livekit.WrappedJoinRequest{JoinRequest: join}
	if compressed {
		var buf bytes.Buffer
		zw := gzip.NewWriter(&buf)
		_, err = zw.Write(join)
		require.NoError(t, err)
		require.NoError(t, zw.Close())
		wrapped.JoinRequest = buf.Bytes()
		wrapped.Compression = livekit.WrappedJoinRequest_GZIP
	}
	data, err := proto.Marshal(wrapped)
	require.NoError(t, err)
	return base64.URLEncoding.EncodeToString(data)
}

func TestVCBridgeAuthRTCAndWHIPConstructors(t *testing.T) {
	conf, err := config.NewConfig("", true, nil, nil)
	require.NoError(t, err)
	cases := []struct {
		name     string
		identity string
		network  any
		want     *routing.BridgeClaim
	}{
		{"local", "bridge:mr2", "local", &routing.BridgeClaim{Network: "local"}},
		{"internal", "bridge:mr2", "internal", &routing.BridgeClaim{Network: "internal"}},
		{"external", "bridge:mr2", "external", &routing.BridgeClaim{Network: "external"}},
		{"fallback", "bridge:mr2", nil, &routing.BridgeClaim{Network: "external", Fallback: true}},
		{"ordinary", "alice", "local", nil},
		{"lookalike", "bridge:a:b", "local", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, path := range []string{"query", "wrapped-none", "wrapped-gzip", "whip"} {
				t.Run(path, func(t *testing.T) {
					allocator := vcAuthRoomAllocator{}
					claims := vcAuthClaims(tc.identity)
					claims["vks_network"] = tc.network
					query := url.Values{"vks_network": {"local"}}
					endpoint := "/rtc"
					if strings.HasPrefix(path, "wrapped-") {
						endpoint = "/rtc/v1"
						query.Set("join_request", vcAuthWrappedJoin(t, path == "wrapped-gzip"))
					} else {
						query.Set("attributes", base64.URLEncoding.EncodeToString([]byte(`{"vks_network":"local","role":"bridge"}`)))
					}
					req := httptest.NewRequest(http.MethodGet, endpoint+"?"+query.Encode(), nil)
					if path == "whip" {
						req = httptest.NewRequest(http.MethodPost, "/whip/v1?vks_network=local", strings.NewReader("v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n"))
						req.Header.Set("Content-Type", "application/sdp")
					}
					vcAuthAuthorize(req, vcAuthSign(t, claims, vcAuthSecret), "query")
					w := httptest.NewRecorder()
					called := false
					vcAuthMiddleware(nil).ServeHTTP(w, req, func(w http.ResponseWriter, req *http.Request) {
						called = true
						var pi routing.ParticipantInit
						var room livekit.RoomName
						if path == "whip" {
							s := &WHIPService{config: conf, roomAllocator: allocator}
							cr, code, err := s.validateCreate(w, req)
							require.NoError(t, err)
							require.Equal(t, http.StatusOK, code)
							require.NotNil(t, cr)
							pi, room = cr.ParticipantInit, cr.RoomName
						} else {
							s := &RTCService{limits: conf.Limit, roomAllocator: allocator}
							var code int
							var err error
							room, pi, code, err = s.validateInternal(logger.GetLogger(), req, path != "query", true)
							require.NoError(t, err)
							require.Equal(t, http.StatusOK, code)
						}
						require.Equal(t, livekit.RoomName(vcAuthRoom), room)
						require.Equal(t, livekit.ParticipantIdentity(tc.identity), pi.Identity)
						require.Equal(t, vcAuthAPIKey, pi.APIKey)
						require.Equal(t, tc.want, pi.Bridge)
						require.Equal(t, "local", pi.Grants.Attributes["vks_network"])
						require.Equal(t, strings.HasPrefix(path, "wrapped-"), pi.UseSinglePeerConnection)
					})
					require.True(t, called)
					require.Equal(t, http.StatusOK, w.Code)
				})
			}
		})
	}
}

func TestVCBridgeAuthGrantsSessionRoundTrip(t *testing.T) {
	for _, bridge := range []*routing.BridgeClaim{
		{Network: "local"},
		{Network: "internal"},
		{Network: "external"},
		{Network: "external", Fallback: true},
		nil,
	} {
		name := "ordinary"
		identity := "alice"
		if bridge != nil {
			name, identity = bridge.Network, "bridge:mr2"
			if bridge.Fallback {
				name += "-fallback"
			}
		}
		t.Run(name, func(t *testing.T) {
			claims := vcAuthClaims(identity)
			if bridge != nil && !bridge.Fallback {
				claims["vks_network"] = bridge.Network
			}
			req := httptest.NewRequest(http.MethodGet, "/rtc", nil)
			vcAuthAuthorize(req, vcAuthSign(t, claims, vcAuthSecret), "header")
			called := false
			vcAuthMiddleware(nil).ServeHTTP(httptest.NewRecorder(), req, func(w http.ResponseWriter, req *http.Request) {
				called = true
				pi := routing.ParticipantInit{
					Identity:       livekit.ParticipantIdentity(identity),
					Name:           livekit.ParticipantName(GetGrants(req.Context()).Name),
					Grants:         GetGrants(req.Context()),
					Bridge:         bridgeClaimFromContext(req.Context()),
					APIKey:         GetAPIKey(req.Context()),
					TokenExpiresAt: GetTokenExpiresAt(req.Context()),
					ID:             "PA_vc_auth",
				}
				ss, err := pi.ToStartSession(vcAuthRoom, "CO_vc_auth")
				require.NoError(t, err)
				var flattened map[string]json.RawMessage
				require.NoError(t, json.Unmarshal([]byte(ss.GrantsJson), &flattened))
				// Grants stay flat: old readers must still see ordinary permissions.
				require.Contains(t, flattened, "video")
				require.NotContains(t, flattened, "grants")
				if bridge == nil {
					oldJSON, err := json.Marshal(pi.Grants)
					require.NoError(t, err)
					require.Equal(t, string(oldJSON), ss.GrantsJson)
					require.NotContains(t, flattened, "vc_bridge")
				} else {
					require.JSONEq(t, vcAuthJSON(t, bridge), string(flattened["vc_bridge"]))
				}
				wire, err := proto.Marshal(ss)
				require.NoError(t, err)
				decoded := &livekit.StartSession{}
				require.NoError(t, proto.Unmarshal(wire, decoded))
				restored, err := routing.ParticipantInitFromStartSession(decoded, "test-region")
				require.NoError(t, err)
				require.Equal(t, bridge, restored.Bridge)
				require.Equal(t, pi.Grants, restored.Grants)
				require.Equal(t, pi.Identity, restored.Identity)
				require.Equal(t, pi.APIKey, restored.APIKey)
				require.Equal(t, pi.ID, restored.ID)
				require.True(t, pi.TokenExpiresAt.Equal(restored.TokenExpiresAt))
				require.Equal(t, "test-region", restored.Region)
			})
			require.True(t, called)
		})
	}

	t.Run("old-bridge-json", func(t *testing.T) {
		grants := &auth.ClaimGrants{Identity: "bridge:mr2", Video: &auth.VideoGrant{Room: vcAuthRoom, RoomJoin: true}, Attributes: map[string]string{"vks_network": "local"}}
		ss := &livekit.StartSession{Identity: grants.Identity, GrantsJson: vcAuthJSON(t, grants)}
		pi, err := routing.ParticipantInitFromStartSession(ss, "")
		require.NoError(t, err)
		require.Nil(t, pi.Bridge)
		require.Equal(t, grants, pi.Grants)
	})
	t.Run("nil-grants-wire-format", func(t *testing.T) {
		ss, err := (&routing.ParticipantInit{}).ToStartSession(vcAuthRoom, "CO_vc_auth_nil")
		require.NoError(t, err)
		require.Equal(t, "null", ss.GrantsJson)
		pi, err := routing.ParticipantInitFromStartSession(ss, "")
		require.NoError(t, err)
		require.Nil(t, pi.Bridge)
		require.NotNil(t, pi.Grants)
	})
	for _, bad := range []string{"", "{", "[]", `{"video":"not-an-object"}`} {
		t.Run("invalid-"+bad, func(t *testing.T) {
			_, err := routing.ParticipantInitFromStartSession(&livekit.StartSession{GrantsJson: bad}, "")
			require.Error(t, err)
		})
	}
}

func vcAuthJSON(t *testing.T, value any) string {
	t.Helper()
	data, err := json.Marshal(value)
	require.NoError(t, err)
	return string(data)
}
