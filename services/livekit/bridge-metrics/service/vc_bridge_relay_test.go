package service

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/config"
	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	"github.com/livekit/psrpc"
)

type vcRelayHandler func(routing.ParticipantInit, routing.MessageSource, routing.MessageSink) error

func (h vcRelayHandler) Logger(context.Context) logger.Logger { return logger.GetLogger() }

func (h vcRelayHandler) HandleSession(_ context.Context, pi routing.ParticipantInit, _ livekit.ConnectionID, source routing.MessageSource, sink routing.MessageSink) error {
	return h(pi, source, sink)
}

type vcRelayAllocator struct{ vcAuthRoomAllocator }

func (vcRelayAllocator) SelectRoomNode(context.Context, livekit.RoomName, livekit.NodeID) error {
	return nil
}

func vcRelay(t *testing.T, handler vcRelayHandler) *RTCService {
	t.Helper()
	bus := psrpc.NewLocalMessageBus()
	cfg := config.SignalRelayConfig{
		RetryTimeout: time.Second, MinRetryInterval: 20 * time.Millisecond,
		MaxRetryInterval: 20 * time.Millisecond, StreamBufferSize: 16,
	}
	node, err := routing.NewLocalNode(nil)
	require.NoError(t, err)
	client, err := routing.NewSignalClient(node.NodeID(), bus, cfg)
	require.NoError(t, err)
	server, err := NewSignalServer(node.NodeID(), "region", bus, cfg, handler)
	require.NoError(t, err)
	require.NoError(t, server.Start())
	t.Cleanup(server.Stop)
	return &RTCService{
		roomAllocator: vcRelayAllocator{},
		router:        routing.NewLocalRouter(node, client, nil, config.NodeStatsConfig{}),
	}
}

func TestVCBridgeLocalRelay(t *testing.T) {
	received := make(chan routing.ParticipantInit, 1)
	s := vcRelay(t, func(pi routing.ParticipantInit, _ routing.MessageSource, sink routing.MessageSink) error {
		received <- pi
		defer sink.Close()
		return sink.WriteMessage(&livekit.SignalResponse{Message: &livekit.SignalResponse_Pong{Pong: 123}})
	})
	pi := routing.ParticipantInit{
		Identity: "bridge:mr2", Bridge: &routing.BridgeClaim{Network: "external", Fallback: true},
		Grants: &auth.ClaimGrants{Identity: "bridge:mr2", Video: &auth.VideoGrant{RoomJoin: true, Room: "room"}},
	}
	cr, response, err := s.startConnection(t.Context(), "room", pi, 3*time.Second)
	require.NoError(t, err)
	defer cr.RequestSink.Close()
	defer cr.ResponseSource.Close()
	require.EqualValues(t, 123, response.GetPong())
	got := <-received
	require.Equal(t, pi.Bridge, got.Bridge)
	require.Equal(t, pi.Grants, got.Grants)
}

func TestVCBridgeRefreshNumbers(t *testing.T) {
	const secret = "server-refresh-secret"
	const n = json.Number("9007199254740993")
	raw, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"number": n}).SignedString([]byte(secret))
	require.NoError(t, err)
	refreshed, err := signBridgeRefresh(raw, "internal", secret)
	require.NoError(t, err)
	token, err := jwt.Parse(refreshed, func(*jwt.Token) (any, error) { return []byte(secret), nil }, jwt.WithJSONNumber())
	require.NoError(t, err)
	require.Equal(t, n, token.Claims.(jwt.MapClaims)["number"])
	_, err = signBridgeRefresh("malformed", "internal", secret)
	require.Error(t, err)
}
