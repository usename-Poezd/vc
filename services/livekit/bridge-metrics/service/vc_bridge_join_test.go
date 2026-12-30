package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/protobuf/proto"

	"github.com/livekit/mediatransportutil/pkg/rtcconfig"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	"github.com/livekit/protocol/logger/zaputil"
	"github.com/livekit/protocol/utils"
	"github.com/livekit/psrpc"

	"github.com/livekit/livekit-server/pkg/config"
	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/livekit-server/pkg/routing/routingfakes"
	"github.com/livekit/livekit-server/pkg/rtc"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/telemetry/prometheus"
	"github.com/livekit/livekit-server/pkg/telemetry/telemetryfakes"
)

const (
	vcJoinKey           = "vc-join-original"
	vcJoinSecret        = "vc-join-original-secret-at-least-32-bytes"
	vcJoinNextKey       = "vc-join-next"
	vcJoinNextKeySecret = "vc-join-next-secret-at-least-32-bytes"
	vcJoinWarning       = "missing or invalid vks_network for Bridge; using external"
)

// StartSession obtains the new participant's logger from the package logger,
// rather than the request context. Keep the observer scoped to a sequential test
// and restore the logger only after the managers registered below have stopped.
func vcJoinObserve(t *testing.T) *observer.ObservedLogs {
	t.Helper()
	core, logs := observer.New(zapcore.WarnLevel)
	l, err := logger.NewZapLogger(&logger.Config{Level: "warn"}, logger.WithTee(zaputil.NewTee(func(zapcore.LevelEnabler) zapcore.Core {
		return core
	})))
	require.NoError(t, err)
	previous := logger.GetLogger()
	logger.SetLogger(l, t.Name())
	t.Cleanup(func() { logger.SetLogger(previous, "") })
	return logs
}

func vcJoinManager(t *testing.T, maxParticipants uint32) *RoomManager {
	t.Helper()
	require.NoError(t, prometheus.Init("test", livekit.NodeType_SERVER))
	conf, err := config.NewConfig("", true, nil, nil)
	require.NoError(t, err)
	conf.RTC.TCPPort = 0
	conf.RTC.UDPPort = rtcconfig.PortRange{}
	conf.Room.MaxParticipants = maxParticipants
	conf.Keys = map[string]string{vcJoinKey: vcJoinSecret, vcJoinNextKey: vcJoinNextKeySecret}
	node, err := routing.NewLocalNode(conf)
	require.NoError(t, err)
	router := &routingfakes.FakeRouter{}
	router.GetNodeForRoomReturns(node.Clone(), nil)
	store := NewLocalStore()
	allocator, err := NewRoomAllocator(conf, router, store)
	require.NoError(t, err)
	rm, err := NewLocalRoomManager(conf, store, node, router, allocator,
		&telemetryfakes.FakeTelemetryService{}, nil, store, nil,
		utils.NewDefaultTimedVersionGenerator(), nil, psrpc.NewLocalMessageBus(), nil)
	require.NoError(t, err)
	t.Cleanup(rm.Stop)
	return rm
}

// Only handshakes and refreshes are relevant here; SDP and room updates still
// traverse the real participant signaller but do not fill the capture channel.
type vcJoinSink struct {
	*routing.NullMessageSink
	responses chan *livekit.SignalResponse
}

func vcJoinNewSink(id livekit.ConnectionID) *vcJoinSink {
	return &vcJoinSink{NullMessageSink: routing.NewNullMessageSink(id), responses: make(chan *livekit.SignalResponse, 64)}
}

func (s *vcJoinSink) WriteMessage(msg proto.Message) error {
	response, ok := msg.(*livekit.SignalResponse)
	if !ok {
		return fmt.Errorf("unexpected signal message %T", msg)
	}
	if response.GetJoin() != nil || response.GetReconnect() != nil || response.GetRefreshToken() != "" {
		s.responses <- proto.Clone(response).(*livekit.SignalResponse)
	}
	return nil
}

func vcJoinResponse(t *testing.T, sink *vcJoinSink, matches func(*livekit.SignalResponse) bool) *livekit.SignalResponse {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		select {
		case response := <-sink.responses:
			if matches(response) {
				return response
			}
		case <-timer.C:
			t.Fatal("participant did not send the expected signal response")
			return nil
		}
	}
}

func vcJoinRefresh(t *testing.T, sink *vcJoinSink) string {
	t.Helper()
	return vcJoinResponse(t, sink, func(response *livekit.SignalResponse) bool {
		return response.GetRefreshToken() != ""
	}).GetRefreshToken()
}

func vcJoinToken(t *testing.T, identity, room, key string, validFor time.Duration, network any, hasNetwork bool) string {
	t.Helper()
	secret := vcJoinSecret
	if key == vcJoinNextKey {
		secret = vcJoinNextKeySecret
	}
	canSubscribe := false
	raw, err := auth.NewAccessToken(key, secret).
		SetIdentity(identity).
		SetName("bridge:display-name-is-not-an-identity").
		SetMetadata(`{"vks_network":"local"}`).
		SetAttributes(map[string]string{"vks_network": "local", "unchanged": "keep", "delete": "remove"}).
		SetVideoGrant(&auth.VideoGrant{RoomJoin: true, Room: room, CanSubscribe: &canSubscribe}).
		SetRoomConfig(&livekit.RoomConfiguration{EmptyTimeout: 90}).
		SetValidFor(validFor).ToJWT()
	require.NoError(t, err)
	if !hasNetwork {
		return raw
	}
	// This is test-owned issuer material, not the production refresh helper.
	// Preserve JSON numbers when adding the custom claim to the signed token.
	claims := jwt.MapClaims{}
	_, _, err = jwt.NewParser(jwt.WithJSONNumber()).ParseUnverified(raw, claims)
	require.NoError(t, err)
	claims["vks_network"] = network
	claims["vc_join_client_only"] = "must-not-survive-refresh"
	raw, err = jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(secret))
	require.NoError(t, err)
	return raw
}

func vcJoinAuthenticatedInit(t *testing.T, rm *RoomManager, raw string, query bool) routing.ParticipantInit {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, "/rtc", nil)
	if query {
		request.URL.RawQuery = url.Values{"access_token": {raw}}.Encode()
	} else {
		SetAuthorizationToken(request, raw)
	}
	var pi routing.ParticipantInit
	called := false
	response := httptest.NewRecorder()
	NewAPIKeyAuthMiddleware(auth.NewFileBasedKeyProviderFromMap(rm.config.Keys), nil).ServeHTTP(response, request, func(_ http.ResponseWriter, request *http.Request) {
		called = true
		ctx := request.Context()
		grants := GetGrants(ctx)
		require.NotNil(t, grants)
		pi = routing.ParticipantInit{
			Identity:       livekit.ParticipantIdentity(grants.Identity),
			Name:           livekit.ParticipantName(grants.Name),
			Grants:         grants,
			APIKey:         GetAPIKey(ctx),
			TokenExpiresAt: GetTokenExpiresAt(ctx),
			Bridge:         bridgeClaimFromContext(ctx),
			Client:         &livekit.ClientInfo{Sdk: livekit.ClientInfo_GO, Version: "2.0.0", Protocol: int32(types.CurrentProtocol)},
			CreateRoom:     &livekit.CreateRoomRequest{Name: grants.Video.Room},
		}
	})
	require.Equal(t, http.StatusOK, response.Code)
	require.True(t, called, "the stock middleware must verify the token before Join")
	return pi
}

func vcJoinTransport(t *testing.T, pi routing.ParticipantInit) routing.ParticipantInit {
	t.Helper()
	ss, err := pi.ToStartSession(livekit.RoomName(pi.CreateRoom.Name), "CO_vc_join_transport")
	require.NoError(t, err)
	wire, err := proto.Marshal(ss)
	require.NoError(t, err)
	var restored livekit.StartSession
	require.NoError(t, proto.Unmarshal(wire, &restored))
	result, err := routing.ParticipantInitFromStartSession(&restored, "")
	require.NoError(t, err)
	return *result
}

func vcJoinStart(t *testing.T, rm *RoomManager, pi routing.ParticipantInit, id livekit.ConnectionID) (*rtc.ParticipantImpl, *vcJoinSink) {
	t.Helper()
	source := routing.NewNullMessageSource(id)
	sink := vcJoinNewSink(id)
	require.NoError(t, rm.StartSession(context.Background(), pi, source, sink, false))
	room := rm.GetRoom(context.Background(), livekit.RoomName(pi.CreateRoom.Name))
	require.NotNil(t, room)
	participant, ok := room.GetParticipant(pi.Identity).(*rtc.ParticipantImpl)
	require.True(t, ok, "StartSession must create a real RTC participant")
	if pi.Reconnect {
		vcJoinResponse(t, sink, func(response *livekit.SignalResponse) bool { return response.GetReconnect() != nil })
	} else {
		joined := vcJoinResponse(t, sink, func(response *livekit.SignalResponse) bool { return response.GetJoin() != nil })
		require.Equal(t, string(participant.ID()), joined.GetJoin().GetParticipant().GetSid())
	}
	return participant, sink
}

func vcJoinAssertToken(t *testing.T, rm *RoomManager, p *rtc.ParticipantImpl, raw, network string, notBefore time.Time) {
	t.Helper()
	verifier, err := auth.ParseAPIToken(raw)
	require.NoError(t, err)
	require.Equal(t, p.APIKey(), verifier.APIKey(), "refresh must retain the original signing key")
	registered, grants, err := verifier.Verify(rm.config.Keys[verifier.APIKey()])
	require.NoError(t, err)
	require.Equal(t, string(p.Identity()), grants.Identity)
	expected := p.ClaimGrants()
	require.Equal(t, expected.Name, grants.Name)
	require.Equal(t, expected.Metadata, grants.Metadata)
	require.Equal(t, expected.Attributes, grants.Attributes)
	// Empty source lists are omitted on the JWT wire.
	require.JSONEq(t, vcAuthJSON(t, expected.Video), vcAuthJSON(t, grants.Video))
	require.Equal(t, expected.GetParticipantKind(), grants.GetParticipantKind())
	require.Equal(t, expected.RoomPreset, grants.RoomPreset)
	require.True(t, proto.Equal(expected.GetRoomConfiguration(), grants.GetRoomConfiguration()))
	require.NotNil(t, registered.IssuedAt)
	require.NotNil(t, registered.NotBefore)
	require.NotNil(t, registered.ExpiresAt)
	require.Equal(t, registered.IssuedAt.Unix(), registered.NotBefore.Unix())
	require.GreaterOrEqual(t, registered.IssuedAt.Unix(), notBefore.Unix())
	require.LessOrEqual(t, registered.IssuedAt.Unix(), time.Now().Unix())
	if p.TokenExpiresAt().After(time.Now().Add(tokenDefaultTTL)) {
		require.InDelta(t, p.TokenExpiresAt().Unix(), registered.ExpiresAt.Unix(), 1, "a longer original expiry must survive refresh")
	} else {
		require.InDelta(t, tokenDefaultTTL.Seconds(), registered.ExpiresAt.Sub(registered.IssuedAt.Time).Seconds(), 1, "a nearly expired token receives the stock TTL floor")
	}
	claims := jwt.MapClaims{}
	parsed, _, err := jwt.NewParser(jwt.WithJSONNumber()).ParseUnverified(raw, claims)
	require.NoError(t, err)
	require.Equal(t, jwt.SigningMethodHS256.Alg(), parsed.Method.Alg())
	require.NotContains(t, claims, "vc_join_client_only", "refresh must be built from server grants, not the incoming JWT payload")
	for _, key := range []string{"iat", "nbf", "exp"} {
		_, ok := claims[key].(json.Number)
		require.True(t, ok, "%s must remain a numeric date", key)
	}
	if network == "" {
		require.NotContains(t, claims, "vks_network", "ordinary participant refreshes must stay ordinary JWTs")
	} else {
		require.Equal(t, network, claims["vks_network"])
	}
	// Both public token entry points must accept each emitted refresh, not just
	// a local JWT parser. Neither path should turn mutable attributes into class.
	for _, query := range []bool{false, true} {
		pi := vcJoinAuthenticatedInit(t, rm, raw, query)
		require.Equal(t, grants, pi.Grants)
		require.Equal(t, verifier.APIKey(), pi.APIKey)
		require.Equal(t, registered.ExpiresAt.Unix(), pi.TokenExpiresAt.Unix())
		if network == "" {
			require.Nil(t, pi.Bridge)
		} else {
			require.Equal(t, &routing.BridgeClaim{Network: network}, pi.Bridge)
		}
	}
}

func vcJoinWarningEntries(logs *observer.ObservedLogs) []observer.LoggedEntry {
	return logs.FilterMessage(vcJoinWarning).All()
}

func TestVCBridgeJoinClassAndWarning(t *testing.T) {
	logs := vcJoinObserve(t)
	for _, tc := range []struct {
		name      string
		identity  string
		network   any
		present   bool
		override  bool
		transport *routing.BridgeClaim
		want      string
		warning   bool
	}{
		{name: "local", identity: "bridge:mr2", network: "local", present: true, want: "local"},
		{name: "internal", identity: "bridge:mr2", network: "internal", present: true, want: "internal"},
		{name: "external", identity: "bridge:mr2", network: "external", present: true, want: "external"},
		{name: "missing signed claim", identity: "bridge:mr2", want: "external", warning: true},
		{name: "invalid signed claim", identity: "bridge:mr2", network: "LOCAL", present: true, want: "external", warning: true},
		{name: "empty signed claim", identity: "bridge:mr2", network: "", present: true, want: "external", warning: true},
		{name: "null signed claim", identity: "bridge:mr2", network: nil, present: true, want: "external", warning: true},
		{name: "numeric signed claim", identity: "bridge:mr2", network: 42, present: true, want: "external", warning: true},
		{name: "object signed claim", identity: "bridge:mr2", network: map[string]string{"network": "internal"}, present: true, want: "external", warning: true},
		{name: "spaced signed claim", identity: "bridge:mr2", network: " local", present: true, want: "external", warning: true},
		{name: "unknown signed claim", identity: "bridge:mr2", network: "unclassified", present: true, want: "external", warning: true},
		{name: "old transport without extension", identity: "bridge:mr2", network: "internal", present: true, override: true, want: "external", warning: true},
		{name: "empty transport class", identity: "bridge:mr2", network: "internal", present: true, override: true, transport: &routing.BridgeClaim{}, want: "external", warning: true},
		{name: "invalid transport class", identity: "bridge:mr2", network: "internal", present: true, override: true, transport: &routing.BridgeClaim{Network: "secret-raw-network"}, want: "external", warning: true},
		{name: "transport fallback marker", identity: "bridge:mr2", network: "external", present: true, override: true, transport: &routing.BridgeClaim{Network: "external", Fallback: true}, want: "external", warning: true},
		{name: "ordinary signed class and display name", identity: "alice", network: "local", present: true},
		{name: "ordinary forged transport", identity: "alice", override: true, transport: &routing.BridgeClaim{Network: "internal", Fallback: true}},
		{name: "empty bridge suffix", identity: "bridge:", override: true, transport: &routing.BridgeClaim{Network: "local", Fallback: true}},
		{name: "colon in bridge suffix", identity: "bridge:a:b", override: true, transport: &routing.BridgeClaim{Network: "local", Fallback: true}},
		{name: "too long bridge suffix", identity: "bridge:" + strings.Repeat("a", 129), override: true, transport: &routing.BridgeClaim{Network: "local", Fallback: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rm := vcJoinManager(t, 0)
			before := len(vcJoinWarningEntries(logs))
			raw := vcJoinToken(t, tc.identity, "vc-join-class", vcJoinKey, 30*time.Minute, tc.network, tc.present)
			pi := vcJoinAuthenticatedInit(t, rm, raw, false)
			require.Len(t, vcJoinWarningEntries(logs), before, "verification is not a Join and must not warn")
			if tc.override {
				pi.Bridge = tc.transport
			}
			pi = vcJoinTransport(t, pi)
			p, sink := vcJoinStart(t, rm, pi, "CO_vc_join_class")
			require.Equal(t, tc.want, p.BridgeNetwork())
			vcJoinAssertToken(t, rm, p, vcJoinRefresh(t, sink), tc.want, time.Time{})
			wantWarnings := before
			if tc.warning {
				wantWarnings++
			}
			entries := vcJoinWarningEntries(logs)
			require.Len(t, entries, wantWarnings)
			if tc.warning {
				entry := entries[len(entries)-1]
				require.Equal(t, zapcore.WarnLevel, entry.Level)
				fields := entry.ContextMap()
				require.EqualValues(t, string(p.ID()), fields["participantID"])
				require.EqualValues(t, tc.identity, fields["participant"])
				encoded, err := json.Marshal(fields)
				require.NoError(t, err)
				require.NotContains(t, string(encoded), raw)
				require.NotContains(t, string(encoded), "secret-raw-network")
				require.NotContains(t, fields, "vks_network")
			}
			// An actual resume may carry a different verified claim, or no
			// transport claim at all. It is not a new connection classification.
			resume := vcJoinAuthenticatedInit(t, rm, vcJoinToken(t, tc.identity, pi.CreateRoom.Name, vcJoinNextKey, time.Hour, "local", true), true)
			resume.Reconnect = true
			resume.ID = "PA_request_sid_is_not_the_existing_participant"
			if tc.override && tc.transport == nil {
				resume.Bridge = nil
			}
			resumed, nextSink := vcJoinStart(t, rm, vcJoinTransport(t, resume), "CO_vc_join_class_resume")
			require.Same(t, p, resumed)
			require.Equal(t, tc.want, resumed.BridgeNetwork())
			vcJoinAssertToken(t, rm, p, vcJoinRefresh(t, nextSink), tc.want, time.Time{})
			require.Len(t, vcJoinWarningEntries(logs), wantWarnings, "neither resume nor refresh may repeat the Join warning")
		})
	}
}

func TestVCBridgeRealParticipantRefresh(t *testing.T) {
	logs := vcJoinObserve(t)
	for _, tc := range []struct {
		name     string
		identity string
		network  string
		validFor time.Duration
	}{
		{name: "local", identity: "bridge:refresh", network: "local", validFor: 45 * time.Minute},
		{name: "internal", identity: "bridge:refresh", network: "internal", validFor: 45 * time.Minute},
		{name: "external", identity: "bridge:refresh", network: "external", validFor: 45 * time.Minute},
		{name: "ordinary", identity: "alice", validFor: 45 * time.Minute},
		{name: "bridge TTL floor", identity: "bridge:refresh", network: "internal", validFor: 45 * time.Second},
		{name: "ordinary TTL floor", identity: "alice", validFor: 45 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rm := vcJoinManager(t, 0)
			pi := vcJoinAuthenticatedInit(t, rm, vcJoinToken(t, tc.identity, "vc-join-refresh", vcJoinKey, tc.validFor, tc.network, tc.network != ""), false)
			started := time.Now()
			p, sink := vcJoinStart(t, rm, vcJoinTransport(t, pi), "CO_vc_join_refresh")
			originalID, originalExpiry := p.ID(), p.TokenExpiresAt()
			vcJoinAssertToken(t, rm, p, vcJoinRefresh(t, sink), tc.network, started)

			changed := time.Now()
			p.SetAttributes(map[string]string{"vks_network": "external", "route": "changed", "delete": ""})
			raw := vcJoinRefresh(t, sink)
			vcJoinAssertToken(t, rm, p, raw, tc.network, changed)
			require.Equal(t, "changed", p.ClaimGrants().Attributes["route"])
			require.Equal(t, "keep", p.ClaimGrants().Attributes["unchanged"])
			require.NotContains(t, p.ClaimGrants().Attributes, "delete")
			require.Equal(t, tc.network, p.BridgeNetwork(), "attributes cannot change the connection class")

			changed = time.Now()
			require.True(t, p.SetPermission(&livekit.ParticipantPermission{CanSubscribe: false, CanPublish: false, CanPublishData: false}))
			raw = vcJoinRefresh(t, sink)
			vcJoinAssertToken(t, rm, p, raw, tc.network, changed)
			require.False(t, p.ClaimGrants().Video.GetCanPublish())
			require.False(t, p.ClaimGrants().Video.GetCanPublishData())

			conflict := "local"
			if tc.network == "local" {
				conflict = "internal"
			}
			resume := vcJoinAuthenticatedInit(t, rm, vcJoinToken(t, tc.identity, pi.CreateRoom.Name, vcJoinNextKey, 3*time.Hour, conflict, true), true)
			resume.Reconnect = true
			resume.ID = "PA_conflicting_request_sid"
			resumed, nextSink := vcJoinStart(t, rm, vcJoinTransport(t, resume), "CO_vc_join_refresh_resume")
			require.Same(t, p, resumed)
			require.Equal(t, originalID, resumed.ID())
			require.Equal(t, originalExpiry, resumed.TokenExpiresAt(), "resume JWT must not replace the original expiry")
			require.Equal(t, vcJoinKey, resumed.APIKey())
			require.Equal(t, tc.network, resumed.BridgeNetwork())
			vcJoinAssertToken(t, rm, resumed, vcJoinRefresh(t, nextSink), tc.network, started)
			require.False(t, resumed.ClaimGrants().Video.GetCanPublish(), "resume must preserve permissions changed on the participant")
			require.Equal(t, "changed", resumed.ClaimGrants().Attributes["route"])

			changed = time.Now()
			resumed.SetAttributes(map[string]string{"after-resume": "yes", "vks_network": conflict})
			vcJoinAssertToken(t, rm, resumed, vcJoinRefresh(t, nextSink), tc.network, changed)
			require.Equal(t, tc.network, resumed.BridgeNetwork())

			changed = time.Now()
			require.True(t, resumed.SetPermission(&livekit.ParticipantPermission{CanSubscribe: false, CanPublish: true, CanPublishData: true}))
			vcJoinAssertToken(t, rm, resumed, vcJoinRefresh(t, nextSink), tc.network, changed)
			require.True(t, resumed.ClaimGrants().Video.GetCanPublish())
			require.True(t, resumed.ClaimGrants().Video.GetCanPublishData())
			require.Equal(t, tc.network, resumed.BridgeNetwork())
		})
	}
	require.Empty(t, vcJoinWarningEntries(logs))
}

func TestVCBridgeFreshJoinAfterResume(t *testing.T) {
	logs := vcJoinObserve(t)
	rm := vcJoinManager(t, 0)
	pi := vcJoinAuthenticatedInit(t, rm, vcJoinToken(t, "bridge:mr2", "vc-join-new-sid", vcJoinKey, time.Hour, "internal", true), false)
	original, sink := vcJoinStart(t, rm, vcJoinTransport(t, pi), "CO_vc_join_original")
	vcJoinAssertToken(t, rm, original, vcJoinRefresh(t, sink), "internal", time.Time{})
	resume := vcJoinAuthenticatedInit(t, rm, vcJoinToken(t, "bridge:mr2", pi.CreateRoom.Name, vcJoinNextKey, 3*time.Hour, "local", true), true)
	resume.Reconnect = true
	resumed, resumedSink := vcJoinStart(t, rm, vcJoinTransport(t, resume), "CO_vc_join_resumed")
	require.Same(t, original, resumed)
	vcJoinAssertToken(t, rm, resumed, vcJoinRefresh(t, resumedSink), "internal", time.Time{})

	fresh := vcJoinAuthenticatedInit(t, rm, vcJoinToken(t, "bridge:mr2", pi.CreateRoom.Name, vcJoinNextKey, 20*time.Minute, "external", true), false)
	replacement, replacementSink := vcJoinStart(t, rm, vcJoinTransport(t, fresh), "CO_vc_join_replacement")
	require.NotEqual(t, original.ID(), replacement.ID())
	require.True(t, original.IsClosed())
	require.Equal(t, "internal", original.BridgeNetwork())
	require.Equal(t, "external", replacement.BridgeNetwork())
	require.Equal(t, vcJoinNextKey, replacement.APIKey())
	vcJoinAssertToken(t, rm, replacement, vcJoinRefresh(t, replacementSink), "external", time.Time{})
	require.Empty(t, vcJoinWarningEntries(logs))
}

func TestVCBridgeJoinFailureDoesNotWarn(t *testing.T) {
	logs := vcJoinObserve(t)
	rm := vcJoinManager(t, 1)
	first := vcJoinAuthenticatedInit(t, rm, vcJoinToken(t, "alice", "vc-join-full", vcJoinKey, time.Hour, nil, false), false)
	p, sink := vcJoinStart(t, rm, vcJoinTransport(t, first), "CO_vc_join_occupant")
	vcJoinAssertToken(t, rm, p, vcJoinRefresh(t, sink), "", time.Time{})
	bridge := vcJoinAuthenticatedInit(t, rm, vcJoinToken(t, "bridge:mr2", first.CreateRoom.Name, vcJoinKey, time.Hour, nil, false), true)
	require.Equal(t, &routing.BridgeClaim{Network: "external", Fallback: true}, bridge.Bridge)
	id := livekit.ConnectionID("CO_vc_join_rejected")
	err := rm.StartSession(context.Background(), vcJoinTransport(t, bridge), routing.NewNullMessageSource(id), vcJoinNewSink(id), false)
	require.ErrorIs(t, err, rtc.ErrMaxParticipantsExceeded)
	room := rm.GetRoom(context.Background(), livekit.RoomName(first.CreateRoom.Name))
	require.Nil(t, room.GetParticipant(bridge.Identity))
	require.Empty(t, vcJoinWarningEntries(logs), "a failed Join must not issue the fallback warning")
	bridge.Reconnect = true
	id = "CO_vc_join_missing_resume"
	require.Error(t, rm.StartSession(context.Background(), vcJoinTransport(t, bridge), routing.NewNullMessageSource(id), vcJoinNewSink(id), false))
	require.Nil(t, room.GetParticipant(bridge.Identity))
	require.Empty(t, vcJoinWarningEntries(logs), "a missing resume participant is not a new Join")
}
