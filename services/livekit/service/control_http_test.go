package service

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/livekit/livekit-server/pkg/config"
	"github.com/livekit/livekit-server/pkg/roomcontrol"
	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/livekit-server/pkg/rtc"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	"github.com/stretchr/testify/require"
)

const managementTestToken = "test-control-secret-at-least-thirty-two-bytes"

func controlTestInit() routing.ParticipantInit {
	grants := &auth.ClaimGrants{Video: &auth.VideoGrant{RoomJoin: true, Room: "meeting"}, Attributes: map[string]string{
		"vks_session_id": "session-random-text", "vks_root_id": "root-test", "vks_root_started_at": "1",
		"vks_is_host": "false", "vks_default_microphone": "false", "vks_default_camera": "false", "vks_default_screen": "false",
	}}
	grants.Video.SetCanSubscribe(true)
	grants.Video.SetCanPublish(false)
	grants.Video.SetCanPublishData(false)
	grants.Video.SetCanUpdateOwnMetadata(false)
	return routing.ParticipantInit{Identity: "guest", Grants: grants, TokenExpiresAt: time.Now().Add(time.Minute), CreateRoom: &livekit.CreateRoomRequest{Name: "meeting"}}
}

func managementRequest(manager *RoomManager, operation, body, token string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/vks/rtc/"+operation, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	response := httptest.NewRecorder()
	manager.rtcManagementHandler(managementTestToken).ServeHTTP(response, req)
	return response
}

func TestRTCManagementAuthenticationAndBoundedBody(t *testing.T) {
	manager := &RoomManager{}
	denied := managementRequest(manager, "inspect", `{"meeting_id":"meeting"}`, "incorrect")
	require.Equal(t, http.StatusUnauthorized, denied.Code)
	for _, body := range []string{`{"meeting_id":"meeting","unknown":true}`, `{"meeting_id":"meeting"} {}`, `{"meeting_id":"` + strings.Repeat("a", rtcManagementBodyLimit) + `"}`} {
		response := managementRequest(manager, "inspect", body, managementTestToken)
		require.Equal(t, http.StatusBadRequest, response.Code)
	}
}

type pausedControlAllocator struct {
	RoomAllocator
	entered chan struct{}
	release chan struct{}
}

func (a *pausedControlAllocator) CreateRoom(ctx context.Context, req *livekit.CreateRoomRequest, explicit bool) (*livekit.Room, *livekit.RoomInternal, *livekit.CreateRoomRequest, bool, error) {
	close(a.entered)
	select {
	case <-a.release:
		return &livekit.Room{Name: req.Name}, &livekit.RoomInternal{}, req, true, nil
	case <-ctx.Done():
		return nil, nil, nil, false, ctx.Err()
	}
}

func TestRTCManagementEndDuringStartSession(t *testing.T) {
	t.Setenv("NODE_ID", "edge-test")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	allocator := &pausedControlAllocator{entered: make(chan struct{}), release: make(chan struct{})}
	manager := &RoomManager{config: &config.Config{}, rooms: make(map[livekit.RoomName]*rtc.Room), roomAllocator: allocator}
	result := make(chan error, 1)
	go func() { result <- manager.StartSession(ctx, controlTestInit(), nil, nil, false) }()
	select {
	case <-allocator.entered:
	case err := <-result:
		t.Fatalf("StartSession returned before allocation: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	response := managementRequest(manager, "end", `{"meeting_id":"meeting"}`, managementTestToken)
	require.Equal(t, http.StatusOK, response.Code)
	close(allocator.release)
	select {
	case err := <-result:
		require.EqualError(t, err, "room_ended")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.Empty(t, manager.pendingControlJoins)
	require.Empty(t, manager.rooms)
}

func TestRTCManagementAbsentEndFencesLateEntry(t *testing.T) {
	t.Setenv("NODE_ID", "edge-test")
	manager := &RoomManager{rooms: make(map[livekit.RoomName]*rtc.Room)}
	for range 2 {
		response := managementRequest(manager, "end", `{"meeting_id":"meeting"}`, managementTestToken)
		require.Equal(t, http.StatusOK, response.Code)
	}
	pi := controlTestInit()
	_, err := manager.beginControlJoin(&pi)
	require.EqualError(t, err, "room_ended")
	require.Empty(t, manager.pendingControlJoins)
}

func TestRTCManagementPendingExpiryInspectionBarrier(t *testing.T) {
	t.Setenv("NODE_ID", "edge-test")
	manager := &RoomManager{rooms: make(map[livekit.RoomName]*rtc.Room)}
	pi := controlTestInit()
	finish, err := manager.beginControlJoin(&pi)
	require.NoError(t, err)
	inspect := func() []roomcontrol.Transport {
		response := managementRequest(manager, "inspect", `{"meeting_id":"meeting"}`, managementTestToken)
		require.Equal(t, http.StatusOK, response.Code)
		var state struct {
			Exists       bool                    `json:"exists"`
			Participants []roomcontrol.Transport `json:"participants"`
		}
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &state))
		require.False(t, state.Exists)
		return state.Participants
	}
	require.Equal(t, []roomcontrol.Transport{{User: "guest", Session: "session-random-text", State: "pending"}}, inspect())
	pi.TokenExpiresAt = time.Now().Add(-time.Second)
	_, err = manager.beginControlJoin(&pi)
	require.EqualError(t, err, "expired_control_token")
	// The earlier operation stays visible after expiry until it actually settles.
	require.Len(t, inspect(), 1)
	finish()
	require.Empty(t, inspect())
	_, err = manager.beginControlJoin(&pi)
	require.EqualError(t, err, "expired_control_token")
}

func TestRTCRejectsStaleRootBeforeRoomCreation(t *testing.T) {
	t.Setenv("NODE_ID", "root-test")
	manager := &RoomManager{rooms: make(map[livekit.RoomName]*rtc.Room)}
	pi := controlTestInit()
	_, err := manager.beginControlJoin(&pi)
	require.EqualError(t, err, "stale_root_incarnation")
	require.Empty(t, manager.pendingControlJoins)
	require.Empty(t, manager.rooms)
}
