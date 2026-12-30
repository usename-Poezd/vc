package service

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/gorilla/websocket"
	promclient "github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/livekit/mediatransportutil/pkg/rtcconfig"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	"github.com/livekit/protocol/utils"
	"github.com/livekit/psrpc"

	"github.com/livekit/livekit-server/pkg/config"
	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/livekit-server/pkg/rtc"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/telemetry"
	"github.com/livekit/livekit-server/pkg/telemetry/prometheus"
	"github.com/livekit/livekit-server/pkg/telemetry/telemetryfakes"
)

const vcBridgeSecret = "vc-bridge-auth-test-secret-at-least-32-bytes"

func vcBridgeToken(t *testing.T, identity string, network any, secret string) string {
	t.Helper()
	claims := jwt.MapClaims{
		"iss":         "vc-test",
		"sub":         identity,
		"exp":         time.Now().Add(time.Hour).Unix(),
		"video":       map[string]any{"room": "vc-room", "roomJoin": true},
		"attributes":  map[string]string{"vks_network": "local"},
		"client_only": true,
	}
	if network != nil {
		claims["vks_network"] = network
	}
	raw, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(secret))
	require.NoError(t, err)
	return raw
}

func TestVCBridgeSignedClaims(t *testing.T) {
	conf, err := config.NewConfig("", true, nil, nil)
	require.NoError(t, err)
	middleware := NewAPIKeyAuthMiddleware(auth.NewFileBasedKeyProviderFromMap(map[string]string{"vc-test": vcBridgeSecret}), nil)
	whip := &WHIPService{config: conf, roomAllocator: &StandardRoomAllocator{config: conf}}
	fallback := &routing.BridgeClaim{Network: "external", Fallback: true}
	for _, tc := range []struct {
		name     string
		identity string
		network  any
		want     *routing.BridgeClaim
	}{
		{"local", "bridge:mr2", "local", &routing.BridgeClaim{Network: "local"}},
		{"internal", "bridge:mr2", "internal", &routing.BridgeClaim{Network: "internal"}},
		{"external", "bridge:mr2", "external", &routing.BridgeClaim{Network: "external"}},
		{"missing", "bridge:mr2", nil, fallback},
		{"wrong type", "bridge:mr2", 42, fallback},
		{"wrong case", "bridge:mr2", "LOCAL", fallback},
		{"ordinary", "alice", "local", nil},
		{"invalid identity", "bridge:a:b", "local", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Neither the query nor the participant attributes may override the signed claim.
			req := httptest.NewRequest(http.MethodPost, "/whip/v1?vks_network=local", strings.NewReader("v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n"))
			req.Header.Set("Content-Type", "application/sdp")
			SetAuthorizationToken(req, vcBridgeToken(t, tc.identity, tc.network, vcBridgeSecret))
			w := httptest.NewRecorder()
			middleware.ServeHTTP(w, req, func(w http.ResponseWriter, r *http.Request) {
				cr, _, err := whip.validateCreate(w, r)
				require.NoError(t, err)
				pi := cr.ParticipantInit
				require.Equal(t, tc.want, pi.Bridge)
				ss, err := pi.ToStartSession(cr.RoomName, "CO_test")
				require.NoError(t, err)
				restored, err := routing.ParticipantInitFromStartSession(ss, "")
				require.NoError(t, err)
				require.Equal(t, tc.want, restored.Bridge)
				require.Equal(t, pi.Grants, restored.Grants)
				w.WriteHeader(http.StatusNoContent)
			})
			require.Equal(t, http.StatusNoContent, w.Code)
		})
	}

	t.Run("wrong signature", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/rtc", nil)
		SetAuthorizationToken(req, vcBridgeToken(t, "bridge:mr2", "local", "wrong-secret"))
		w := httptest.NewRecorder()
		middleware.ServeHTTP(w, req, func(http.ResponseWriter, *http.Request) {
			t.Fatal("accepted an invalid signature")
		})
		require.Equal(t, http.StatusUnauthorized, w.Code)
	})
}

func TestVCBridgeJoinClassification(t *testing.T) {
	fallback := routing.BridgeClaim{Network: "external", Fallback: true}
	require.Equal(t, fallback, bridgeForJoin("bridge:mr2", nil))
	require.Equal(t, fallback, bridgeForJoin("bridge:mr2", &routing.BridgeClaim{Network: "unknown"}))
	require.Equal(t, fallback, bridgeForJoin("bridge:mr2", &fallback))
	require.Empty(t, bridgeForJoin("alice", &routing.BridgeClaim{Network: "internal"}))
}

type vcSignalObserver struct {
	telemetry.TelemetryService
	upstream chan telemetry.StatsKey
}

func (s *vcSignalObserver) TrackStats(_ livekit.RoomID, _ livekit.RoomName, key telemetry.StatsKey, stat *livekit.AnalyticsStat) {
	if key.StreamType() == livekit.StreamType_UPSTREAM && stat.Streams[0].PrimaryBytes > 0 {
		s.upstream <- key
	}
}

func vcBridgeServer(t *testing.T, upstream chan telemetry.StatsKey) string {
	t.Helper()
	require.NoError(t, prometheus.Init("test", livekit.NodeType_SERVER))
	conf, err := config.NewConfig("", true, nil, nil)
	require.NoError(t, err)
	conf.RTC.TCPPort = 0
	conf.RTC.UDPPort = rtcconfig.PortRange{}
	conf.Keys = map[string]string{"vc-test": vcBridgeSecret}
	node, err := routing.NewLocalNode(conf)
	require.NoError(t, err)
	bus := psrpc.NewLocalMessageBus()
	client, err := routing.NewSignalClient(node.NodeID(), bus, conf.SignalRelay)
	require.NoError(t, err)
	router := routing.NewLocalRouter(node, client, nil, config.NodeStatsConfig{})
	store := NewLocalStore()
	allocator, err := NewRoomAllocator(conf, router, store)
	require.NoError(t, err)
	rm, err := NewLocalRoomManager(conf, store, node, router, allocator,
		&telemetryfakes.FakeTelemetryService{}, nil, store, nil,
		utils.NewDefaultTimedVersionGenerator(), nil, bus, nil)
	require.NoError(t, err)
	t.Cleanup(rm.Stop)
	relay, err := NewDefaultSignalServer(node, bus, conf.SignalRelay, router, rm)
	require.NoError(t, err)
	require.NoError(t, relay.Start())
	t.Cleanup(relay.Stop)
	stats := &vcSignalObserver{telemetry.NewTelemetryService(nil, telemetry.NewAnalyticsService(conf, node)), upstream}
	t.Cleanup(stats.Stop)
	svc := NewRTCService(conf, allocator, router, stats)
	middleware := NewAPIKeyAuthMiddleware(auth.NewFileBasedKeyProviderFromMap(conf.Keys), nil)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		middleware.ServeHTTP(w, r, svc.v0)
	}))
	t.Cleanup(server.Close)
	return fmt.Sprintf("ws%s/rtc?protocol=%d", strings.TrimPrefix(server.URL, "http"), types.CurrentProtocol)
}

func TestVCBridgeResumeSignal(t *testing.T) {
	upstream := make(chan telemetry.StatsKey, 1)
	url := vcBridgeServer(t, upstream)
	connect := func(network, query string) *websocket.Conn {
		t.Helper()
		raw := vcBridgeToken(t, "bridge:mr2", network, vcBridgeSecret)
		ws, _, err := websocket.DefaultDialer.Dial(url+query, http.Header{"Authorization": {"Bearer " + raw}})
		require.NoError(t, err)
		t.Cleanup(func() { ws.Close() })
		require.NoError(t, ws.SetReadDeadline(time.Now().Add(5*time.Second)))
		return ws
	}
	read := func(ws *websocket.Conn) *livekit.SignalResponse {
		t.Helper()
		_, data, err := ws.ReadMessage()
		require.NoError(t, err)
		var msg livekit.SignalResponse
		require.NoError(t, proto.Unmarshal(data, &msg))
		return &msg
	}

	first := connect("internal", "")
	sid := livekit.ParticipantID(read(first).GetJoin().GetParticipant().GetSid())
	require.NotEmpty(t, sid)
	var refresh string
	for refresh == "" {
		refresh = read(first).GetRefreshToken()
	}
	token, err := jwt.Parse(refresh, func(*jwt.Token) (any, error) { return []byte(vcBridgeSecret), nil })
	require.NoError(t, err)
	claims := token.Claims.(jwt.MapClaims)
	require.Equal(t, "internal", claims["vks_network"])
	require.NotContains(t, claims, "client_only")

	// Only the resumed socket sends data. Its report must use the original SID and network.
	resumed := connect("local", "&reconnect=1&sid=PA_wrong")
	require.NotNil(t, read(resumed).GetReconnect())
	ping, err := proto.Marshal(&livekit.SignalRequest{Message: &livekit.SignalRequest_Ping{Ping: 42}})
	require.NoError(t, err)
	require.NoError(t, resumed.WriteMessage(websocket.BinaryMessage, ping))
	for read(resumed).GetPong() == 0 {
	}
	require.NoError(t, resumed.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")))
	select {
	case got := <-upstream:
		track := rtc.BytesTrackIDForParticipantID(rtc.BytesTrackTypeSignal, sid)
		want := telemetry.StatsKeyForData("", livekit.StreamType_UPSTREAM, sid, track).WithBridgeBytes(prometheus.BridgeBytesFor("internal"))
		require.True(t, got == want, "unexpected resume stats key: %v", got)
	case <-time.After(5 * time.Second):
		t.Fatal("missing signal report after resume")
	}
}

type vcResumeRequest struct {
	id   livekit.ParticipantID
	sink routing.MessageSink
}

type vcResumeRelay chan vcResumeRequest

func (vcResumeRelay) Logger(context.Context) logger.Logger { return logger.GetLogger() }

func (r vcResumeRelay) HandleSession(_ context.Context, pi routing.ParticipantInit, _ livekit.ConnectionID, _ routing.MessageSource, sink routing.MessageSink) error {
	if pi.BridgeResume != nil {
		return fmt.Errorf("local resume handle leaked into relay")
	}
	r <- vcResumeRequest{pi.ID, sink}
	return nil
}

// Retain the local handle to check that late replies cannot update it.
type vcAttemptRouter struct {
	routing.MessageRouter
	resume *routing.BridgeResume
}

func (r *vcAttemptRouter) StartParticipantSignal(ctx context.Context, room livekit.RoomName, pi routing.ParticipantInit) (routing.StartParticipantSignalResults, error) {
	r.resume = pi.BridgeResume
	return r.MessageRouter.StartParticipantSignal(ctx, room, pi)
}

func TestVCBridgeResumeAttempts(t *testing.T) {
	const parallel = 4
	conf, err := config.NewConfig("", true, nil, nil)
	require.NoError(t, err)
	node, err := routing.NewLocalNode(conf)
	require.NoError(t, err)
	bus := psrpc.NewLocalMessageBus()
	client, err := routing.NewSignalClient(node.NodeID(), bus, conf.SignalRelay)
	require.NoError(t, err)
	router := routing.NewLocalRouter(node, client, nil, config.NodeStatsConfig{})
	allocator, err := NewRoomAllocator(conf, router, NewLocalStore())
	require.NoError(t, err)
	requests := make(vcResumeRelay, parallel+2)
	relay, err := NewSignalServer(node.NodeID(), node.Region(), bus, conf.SignalRelay, requests)
	require.NoError(t, err)
	require.NoError(t, relay.Start())
	t.Cleanup(relay.Stop)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	type result struct {
		id      livekit.ParticipantID
		conn    connectionResult
		reply   *livekit.SignalResponse
		attempt *routing.BridgeResume
		err     error
	}
	connect := func(id livekit.ParticipantID, timeout time.Duration) result {
		r := &vcAttemptRouter{MessageRouter: router}
		svc := &RTCService{router: r, roomAllocator: allocator}
		pi := routing.ParticipantInit{
			ID: id, Identity: "bridge:mr2", Reconnect: true,
			Bridge: &routing.BridgeClaim{Network: "local"},
		}
		cr, reply, err := svc.startConnection(ctx, "room", pi, timeout)
		if err == nil {
			cr.RequestSink.Close()
			cr.ResponseSource.Close()
		}
		return result{id, cr, reply, r.resume, err}
	}

	expired := connect("timeout", 20*time.Millisecond)
	require.ErrorContains(t, expired.err, "timed out")
	require.NotNil(t, expired.attempt)

	// Hold every reply until all attempts for the same identity are in flight.
	results := make(chan result, parallel+1)
	for i := range parallel {
		id := livekit.ParticipantID(fmt.Sprintf("request_%d", i))
		go func() { results <- connect(id, 5*time.Second) }()
	}
	go func() { results <- connect("refused", 5*time.Second) }()
	pending := make(map[livekit.ParticipantID]routing.MessageSink)
	for range parallel + 2 {
		select {
		case req := <-requests:
			t.Cleanup(req.sink.Close)
			require.NotContains(t, pending, req.id)
			pending[req.id] = req.sink
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	late := routing.BridgeResumeInfo{Network: "external"}
	require.Equal(t, expired.conn.ConnectionID, pending["timeout"].ConnectionID())
	routing.ResolveBridgeResume(expired.conn.ConnectionID, late)
	require.Nil(t, expired.attempt.Result())
	delete(pending, "timeout")

	info := func(id livekit.ParticipantID) routing.BridgeResumeInfo {
		return routing.BridgeResumeInfo{Network: "internal", ParticipantID: "actual_" + id, RoomID: "RM_active"}
	}
	for id, sink := range pending {
		if id == "refused" {
			require.NoError(t, sink.WriteMessage(leaveResponse(livekit.LeaveRequest_RECONNECT)))
			continue
		}
		routing.ResolveBridgeResume(sink.ConnectionID(), info(id))
		require.NoError(t, sink.WriteMessage(&livekit.SignalResponse{Message: &livekit.SignalResponse_Reconnect{Reconnect: &livekit.ReconnectResponse{}}}))
	}
	for range pending {
		got := <-results
		require.NoError(t, got.err)
		require.NotNil(t, got.attempt)
		require.Equal(t, pending[got.id].ConnectionID(), got.conn.ConnectionID)
		routing.ResolveBridgeResume(got.conn.ConnectionID, late)
		if got.id == "refused" {
			require.NotNil(t, got.reply.GetLeave())
			require.Nil(t, got.conn.BridgeResume)
			require.Nil(t, got.attempt.Result())
			continue
		}
		want := info(got.id)
		require.Equal(t, &want, got.conn.BridgeResume)
		require.Equal(t, &want, got.attempt.Result(), "completed attempt accepted a late reply")
	}
}

func TestVCBridgeEmbeddedTURN(t *testing.T) {
	require.NoError(t, prometheus.Init("test", livekit.NodeType_SERVER))
	snapshot := func() map[string]uint64 {
		t.Helper()
		families, err := promclient.DefaultGatherer.Gather()
		require.NoError(t, err)
		totals := make(map[string]uint64)
		for _, f := range families {
			if f.GetName() != "livekit_packet_bytes" && f.GetName() != "vc_bridge_bytes_total" {
				continue
			}
			for _, m := range f.Metric {
				var direction, network string
				for _, label := range m.Label {
					switch label.GetName() {
					case "direction":
						direction = label.GetValue()
					case "network":
						network = ":" + label.GetValue()
					}
				}
				totals[direction+network] += uint64(m.GetCounter().GetValue())
			}
		}
		return totals
	}

	before := snapshot()
	peer := listenUDP(t)
	relay := allocateTestTurnRelay(t, false, peer.LocalAddr().(*net.UDPAddr).Port)
	exchange := func(src, dst net.PacketConn, addr net.Addr, data string) net.Addr {
		t.Helper()
		_, err := src.WriteTo([]byte(data), addr)
		require.NoError(t, err)
		require.NoError(t, dst.SetReadDeadline(time.Now().Add(2*time.Second)))
		var buf [64]byte
		n, from, err := dst.ReadFrom(buf[:])
		require.NoError(t, err)
		require.Equal(t, data, string(buf[:n]))
		return from
	}

	from := exchange(relay, peer, peer.LocalAddr(), "to media")
	exchange(peer, relay, from, "from media")
	require.Equal(t, before, snapshot(), "embedded TURN must not count media bytes again")

	svc := telemetry.NewTelemetryService(nil, telemetry.NullAnalyticService{})
	for stream, n := range map[livekit.StreamType]uint64{livekit.StreamType_UPSTREAM: 120, livekit.StreamType_DOWNSTREAM: 240} {
		key := telemetry.StatsKeyForTrack("", stream, "PA_relay", "TR_media", livekit.TrackSource_CAMERA, livekit.TrackType_VIDEO)
		svc.TrackStats("RM_turn", "turn", key.WithBridgeBytes(prometheus.BridgeBytesFor("internal")), &livekit.AnalyticsStat{
			Streams: []*livekit.AnalyticsStream{{PrimaryPackets: 1, PrimaryBytes: n}},
		})
	}
	svc.Stop()
	before["incoming"] += 120
	before["incoming:internal"] += 120
	before["outgoing"] += 240
	before["outgoing:internal"] += 240
	require.Equal(t, before, snapshot())
}
