package rtc

import (
	"bufio"
	"context"
	"encoding/json"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/pion/webrtc/v4"

	"github.com/livekit/livekit-server/pkg/roomcontrol"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	"github.com/stretchr/testify/require"
)

func bridgeControlTestRoom(t *testing.T) (*Room, string) {
	t.Helper()
	binary, err := exec.LookPath("nats-server")
	if err != nil {
		t.Skip("NATS integration requires nats-server on PATH")
	}
	cmd := exec.Command(binary, "-a", "127.0.0.1", "-p", "-1", "--user", "audio-origin-1", "--pass", "secret")
	stderr, err := cmd.StderrPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	exited, ready := make(chan struct{}), make(chan string, 1)
	go func() { _ = cmd.Wait(); close(exited) }()
	t.Cleanup(func() { _ = cmd.Process.Kill(); <-exited })
	go func() {
		scanner := bufio.NewScanner(stderr)
		for scanner.Scan() {
			if _, address, found := strings.Cut(scanner.Text(), "Listening for client connections on "); found {
				select {
				case ready <- "nats://" + strings.TrimSpace(address):
				default:
				}
			}
		}
	}()
	var endpoint string
	select {
	case endpoint = <-ready:
	case <-exited:
		t.Fatal("NATS exited before listening")
	case <-time.After(4 * time.Second):
		t.Fatal("NATS did not begin listening")
	}
	bus, err := roomcontrol.Connect("origin-1", endpoint, "secret", "")
	require.NoError(t, err)
	t.Cleanup(bus.Close)
	return &Room{protoRoom: &livekit.Room{Name: "meeting"}, control: bus.BindRoom("meeting"), closed: make(chan struct{})}, endpoint
}

func bridgeControlTestParticipant(t *testing.T) *ParticipantImpl {
	t.Helper()
	p := newParticipantForTestWithOpts("bridge:edge-1", &participantOpts{
		permissions: &livekit.ParticipantPermission{CanPublish: true, CanSubscribe: true},
	})
	grants := p.ClaimGrants().Clone()
	grants.Video.RoomJoin = true
	grants.Video.Room = "meeting"
	grants.Video.SetCanUpdateOwnMetadata(false)
	grants.Attributes = map[string]string{"vks_origin_id": "origin-1", "vks_bridge_command": "11111111-2222-4333-8444-abcdefabcdef"}
	p.grants.Store(grants)
	t.Cleanup(func() { _ = p.Close(true, types.ParticipantCloseReasonClientRequestLeave, false); <-p.CloseDone() })
	return p
}

func TestBridgeControlSignedCoordinates(t *testing.T) {
	r, _ := bridgeControlTestRoom(t)
	p := bridgeControlTestParticipant(t)
	original := p.ClaimGrants()
	origin, edge, command, valid := r.bridgeCoordinates(p)
	require.True(t, valid)
	require.Equal(t, "origin-1", origin)
	require.Equal(t, "edge-1", edge)
	require.Equal(t, original.Attributes["vks_bridge_command"], command)
	cases := map[string]func(*auth.ClaimGrants){
		"missing origin":       func(g *auth.ClaimGrants) { delete(g.Attributes, "vks_origin_id") },
		"wrong endpoint":       func(g *auth.ClaimGrants) { g.Attributes["vks_origin_id"] = "other-origin" },
		"same endpoints":       func(g *auth.ClaimGrants) { g.Attributes["vks_origin_id"] = "edge-1" },
		"missing command":      func(g *auth.ClaimGrants) { delete(g.Attributes, "vks_bridge_command") },
		"noncanonical command": func(g *auth.ClaimGrants) { g.Attributes["vks_bridge_command"] = strings.ToUpper(command) },
		"human claim":          func(g *auth.ClaimGrants) { g.Attributes["vks_join_id"] = "join" },
		"empty human claim":    func(g *auth.ClaimGrants) { g.Attributes["vks_join_id"] = "" },
		"edge admission claim": func(g *auth.ClaimGrants) { g.Attributes["vks_bridge_session"] = "command:instance" },
		"another room":         func(g *auth.ClaimGrants) { g.Video.Room = "another" },
		"no room join":         func(g *auth.ClaimGrants) { g.Video.RoomJoin = false },
		"no media publication": func(g *auth.ClaimGrants) { g.Video.SetCanPublish(false) },
		"no subscription":      func(g *auth.ClaimGrants) { g.Video.SetCanSubscribe(false) },
		"data publication":     func(g *auth.ClaimGrants) { g.Video.SetCanPublishData(true) },
		"mutable metadata":     func(g *auth.ClaimGrants) { g.Video.SetCanUpdateOwnMetadata(true) },
		"hidden":               func(g *auth.ClaimGrants) { g.Video.Hidden = true },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			grants := original.Clone()
			mutate(grants)
			p.grants.Store(grants)
			_, _, _, valid := r.bridgeCoordinates(p)
			require.False(t, valid)
			p.grants.Store(original)
		})
	}
	foreign := newParticipantForTest("guest")
	t.Cleanup(func() {
		_ = foreign.Close(true, types.ParticipantCloseReasonClientRequestLeave, false)
		<-foreign.CloseDone()
	})
	foreign.grants.Store(original.Clone())
	_, _, _, valid = r.bridgeCoordinates(foreign)
	require.False(t, valid, "even valid Bridge claims do not turn a human identity into a Bridge")
}

func TestPermissionManagedTransportWithoutAudioSlots(t *testing.T) {
	r, endpoint := bridgeControlTestRoom(t)
	api, err := nats.Connect(endpoint, nats.UserInfo("audio-origin-1", "secret"))
	require.NoError(t, err)
	defer api.Close()
	_, err = api.Subscribe("roomctl.api.admit.origin-1", func(msg *nats.Msg) {
		admission := roomcontrol.Admission{
			Version: 1, Meeting: "meeting", User: "alice", Join: "join",
			Node: "origin-1", Origin: "origin-1", Generation: 1,
		}
		data, err := json.Marshal(admission)
		if err == nil {
			_ = msg.Respond(data)
		}
	})
	require.NoError(t, err)
	require.NoError(t, api.Flush())
	p := permissionParticipant(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	session, err := r.AdmitControl(ctx, string(p.Identity()), "join", string(p.ID()), "")
	require.NoError(t, err)
	defer session.Close()
	require.True(t, r.BindControlParticipant(p, session))
	require.Nil(t, p.slots.Load())
	require.True(t, p.applyControlPermission(session, roomcontrol.MediaPermissions{Camera: true}))
	require.True(t, p.ClaimGrants().Video.GetCanPublishSource(livekit.TrackSource_CAMERA))
	require.False(t, p.ClaimGrants().Video.GetCanPublishSource(livekit.TrackSource_MICROPHONE))
	require.False(t, p.ClaimGrants().Video.GetCanPublishSource(livekit.TrackSource_SCREEN_SHARE_AUDIO))
	require.True(t, p.applyControlPermission(session, roomcontrol.MediaPermissions{Camera: true}), "equal grants are successful")
	require.Nil(t, p.slots.Load(), "permission application never creates an audio subscription")
}

func TestBridgeControlStaleOpenCannotReplaceRegistration(t *testing.T) {
	r, _ := bridgeControlTestRoom(t)
	previous, current := bridgeControlTestParticipant(t), bridgeControlTestParticipant(t)
	require.True(t, r.BindControlParticipant(previous, nil))
	require.True(t, r.BindControlParticipant(current, nil))
	pc, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	require.NoError(t, err)
	defer pc.Close()
	dc, err := pc.CreateDataChannel(bridgeControlLabel, nil)
	require.NoError(t, err)
	released := 0
	previous.openBridgeControl(dc, func() { released++ })
	require.Equal(t, 1, released)
	r.controlBridgeMu.Lock()
	require.Same(t, current, r.controlBridges["edge-1"])
	require.False(t, current.bridgeClaimed)
	require.Nil(t, current.bridgeLink)
	r.controlBridgeMu.Unlock()
	require.False(t, current.IsClosed())
	previous.closeBridgeControl()
	r.controlBridgeMu.Lock()
	require.Same(t, current, r.controlBridges["edge-1"])
	r.controlBridgeMu.Unlock()
}
