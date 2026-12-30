package service

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/livekit-server/pkg/rtc"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/telemetry"
	"github.com/livekit/livekit-server/pkg/telemetry/prometheus"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
)

type vcSignalReport struct {
	room livekit.RoomID
	key  telemetry.StatsKey
	n    uint64
}

type vcSignalObserver struct {
	telemetry.TelemetryService
	reports chan vcSignalReport
}

func (s *vcSignalObserver) TrackStats(id livekit.RoomID, name livekit.RoomName, key telemetry.StatsKey, stat *livekit.AnalyticsStat) {
	s.TelemetryService.TrackStats(id, name, key, stat)
	s.reports <- vcSignalReport{id, key, stat.Streams[0].PrimaryBytes}
}

func TestVCBridgeResumeSignal(t *testing.T) {
	rm := vcJoinManager(t, 0)
	const room = "vc-resume"
	initial := vcJoinToken(t, "bridge:mr2", room, vcJoinKey, time.Hour, "internal", true)
	p, _ := vcJoinStart(t, rm, vcJoinAuthenticatedInit(t, rm, initial, false), "CO_first")
	roomID := rm.GetRoom(t.Context(), room).ID()
	s := vcRelay(t, func(pi routing.ParticipantInit, source routing.MessageSource, sink routing.MessageSink) error {
		return rm.StartSession(context.Background(), pi, source, sink, false)
	})
	svc := &vcSignalObserver{
		TelemetryService: telemetry.NewTelemetryService(nil, telemetry.NewAnalyticsService(rm.config, rm.currentNode)),
		reports:          make(chan vcSignalReport, 8),
	}
	defer svc.Stop()
	s = NewRTCService(rm.config, s.roomAllocator, s.router, svc)
	middleware := NewAPIKeyAuthMiddleware(auth.NewFileBasedKeyProviderFromMap(rm.config.Keys), nil)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		middleware.ServeHTTP(w, r, s.v0)
	}))
	defer server.Close()
	url := fmt.Sprintf("ws%s/rtc?reconnect=1&sid=PA_wrong&protocol=%d", strings.TrimPrefix(server.URL, "http"), types.CurrentProtocol)
	conflict := vcJoinToken(t, "bridge:mr2", room, vcJoinNextKey, time.Hour, "local", true)
	ws, _, err := websocket.DefaultDialer.Dial(url, http.Header{"Authorization": {"Bearer " + conflict}})
	require.NoError(t, err)
	defer ws.Close()
	require.NoError(t, ws.SetReadDeadline(time.Now().Add(5*time.Second)))
	ping, err := proto.Marshal(&livekit.SignalRequest{Message: &livekit.SignalRequest_Ping{Ping: 42}})
	require.NoError(t, err)
	require.NoError(t, ws.WriteMessage(websocket.BinaryMessage, ping))
	for {
		_, data, err := ws.ReadMessage()
		require.NoError(t, err)
		var msg livekit.SignalResponse
		require.NoError(t, proto.Unmarshal(data, &msg))
		if msg.GetPong() != 0 {
			break
		}
	}
	require.NoError(t, ws.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")))
	require.Equal(t, "internal", p.BridgeNetwork())
	track := rtc.BytesTrackIDForParticipantID(rtc.BytesTrackTypeSignal, p.ID())
	for _, direction := range []livekit.StreamType{livekit.StreamType_UPSTREAM, livekit.StreamType_DOWNSTREAM} {
		select {
		case got := <-svc.reports:
			require.Equal(t, roomID, got.room)
			want := telemetry.StatsKeyForData("", direction, p.ID(), track).WithBridgeBytes(prometheus.BridgeBytesFor("internal"))
			require.True(t, want == got.key, "signal must use the live participant SID and network")
			require.Positive(t, got.n)
		case <-time.After(5 * time.Second):
			t.Fatal("missing signal report")
		}
	}
}

type vcAttemptRouter struct {
	routing.MessageRouter
	attempts chan *routing.BridgeResume
}

func (r vcAttemptRouter) StartParticipantSignal(ctx context.Context, name livekit.RoomName, pi routing.ParticipantInit) (routing.StartParticipantSignalResults, error) {
	r.attempts <- pi.BridgeResume
	return r.MessageRouter.StartParticipantSignal(ctx, name, pi)
}

func TestVCBridgeResumeAttempts(t *testing.T) {
	const parallel = 4
	pending := make(chan routing.MessageSink, 1)
	ready := make(chan struct{}, parallel)
	release := make(chan struct{})
	s := vcRelay(t, func(pi routing.ParticipantInit, _ routing.MessageSource, sink routing.MessageSink) error {
		if pi.BridgeResume != nil {
			return fmt.Errorf("local resume handle leaked into relay")
		}
		switch pi.ID {
		case "timeout":
			pending <- sink
			return nil
		case "refused":
			defer sink.Close()
			return sink.WriteMessage(leaveResponse(livekit.LeaveRequest_RECONNECT))
		}
		ready <- struct{}{}
		<-release
		routing.ResolveBridgeResume(sink.ConnectionID(), routing.BridgeResumeInfo{
			Network: "internal", ParticipantID: "actual_" + pi.ID, RoomID: "RM_active",
		})
		defer sink.Close()
		return sink.WriteMessage(&livekit.SignalResponse{Message: &livekit.SignalResponse_Reconnect{Reconnect: &livekit.ReconnectResponse{}}})
	})
	attempts := make(chan *routing.BridgeResume, parallel)
	s.router = vcAttemptRouter{s.router, attempts}
	pi := routing.ParticipantInit{Identity: "bridge:mr2", Reconnect: true, Bridge: &routing.BridgeClaim{Network: "local"}, ID: "timeout"}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cr, _, err := s.startConnection(ctx, "room", pi, 20*time.Millisecond)
	require.ErrorContains(t, err, "timed out")
	timedOut := <-attempts
	require.NotNil(t, timedOut)
	var late routing.MessageSink
	select {
	case late = <-pending:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	defer late.Close()
	require.Equal(t, cr.ConnectionID, late.ConnectionID())
	pi.ID = "refused"
	cr, response, err := s.startConnection(ctx, "room", pi, time.Second)
	require.NoError(t, err)
	cr.RequestSink.Close()
	cr.ResponseSource.Close()
	require.NotNil(t, response.GetLeave())
	require.Nil(t, cr.BridgeResume)
	refused := <-attempts
	routing.ResolveBridgeResume(cr.ConnectionID, routing.BridgeResumeInfo{Network: "external"})
	require.Nil(t, refused.Result())

	type result struct {
		id  livekit.ParticipantID
		cr  connectionResult
		err error
	}
	results := make(chan result, parallel)
	for i := range parallel {
		pi.ID = livekit.ParticipantID(fmt.Sprintf("request_%d", i))
		go func(pi routing.ParticipantInit) {
			cr, _, err := s.startConnection(ctx, "room", pi, 5*time.Second)
			results <- result{pi.ID, cr, err}
		}(pi)
	}
	for range parallel {
		select {
		case <-ready:
		case <-ctx.Done():
			close(release)
			t.Fatal(ctx.Err())
		}
	}
	routing.ResolveBridgeResume(late.ConnectionID(), routing.BridgeResumeInfo{Network: "external"})
	close(release)
	require.Nil(t, timedOut.Result())
	seen := map[livekit.ConnectionID]bool{late.ConnectionID(): true, cr.ConnectionID: true}
	for range parallel {
		got := <-results
		require.NoError(t, got.err)
		got.cr.RequestSink.Close()
		got.cr.ResponseSource.Close()
		require.False(t, seen[got.cr.ConnectionID])
		seen[got.cr.ConnectionID] = true
		require.Equal(t, &routing.BridgeResumeInfo{Network: "internal", ParticipantID: "actual_" + got.id, RoomID: "RM_active"}, got.cr.BridgeResume)
		routing.ResolveBridgeResume(got.cr.ConnectionID, routing.BridgeResumeInfo{Network: "external"})
	}
	for range parallel {
		require.Equal(t, "internal", (<-attempts).Result().Network, "completed attempts must be unregistered")
	}
}
