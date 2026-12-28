package media

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"dipl/bridge/internal/rtpbuf"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

func TestRunCancelledBeforeJoin(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	if err := Run(ctx, "invalid", "secret-upstream", "invalid", "secret-edge", "56eab408-5b9d-4c75-9bab-0a6caf1c9406", func(<-chan struct{}) { called = true }); err != nil {
		t.Fatal(err)
	}
	if called {
		t.Fatal("cancelled session announced ready")
	}
}

func TestReadinessRequiresBothTransportsAndActiveMedia(t *testing.T) {
	for _, tc := range []struct {
		name                              string
		published, muted, forwarded, want bool
	}{
		{"awaiting publication", false, false, false, false},
		{"muted awaiting publication", false, true, false, false},
		{"active awaiting RTP", true, false, false, false},
		{"active forwarding", true, false, true, true},
		{"muted without packets", true, true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := publicationReady(tc.published, tc.muted, tc.forwarded); got != tc.want {
				t.Fatalf("publicationReady = %v, want %v", got, tc.want)
			}
		})
	}
	states := []webrtc.PeerConnectionState{webrtc.PeerConnectionStateNew, webrtc.PeerConnectionStateConnecting, webrtc.PeerConnectionStateConnected, webrtc.PeerConnectionStateDisconnected, webrtc.PeerConnectionStateFailed, webrtc.PeerConnectionStateClosed}
	for _, upstream := range states {
		for _, edge := range states {
			want := upstream == webrtc.PeerConnectionStateConnected && edge == webrtc.PeerConnectionStateConnected
			if got := transportsReady(upstream, edge); got != want {
				t.Fatalf("transportsReady(%v, %v) = %v", upstream, edge, got)
			}
		}
	}
}

func TestStarSourceSelectionRejectsLoopsAndServiceSources(t *testing.T) {
	for _, tc := range []struct {
		name, participant, trackName, want string
		fromEdge                           bool
	}{
		{"origin user", "speaker-origin", "camera", "speaker-origin", false},
		{"edge user", "speaker-edge", "camera", "speaker-edge", true},
		{"direct track name cannot spoof user", "speaker-edge", "other-user", "speaker-edge", true},
		{"other edge through origin", "bridge:edge-2", "speaker-edge-2", "speaker-edge-2", false},
		{"own upstream publication", "bridge:edge-1", "speaker-edge-1", "", false},
		{"own edge publication", "bridge:edge-1", "speaker-origin", "", true},
		{"other bridge on edge", "bridge:edge-2", "speaker-edge-2", "", true},
		{"bridge missing node", "bridge:", "speaker", "", false},
		{"bridge invalid node", "bridge:edge:2", "speaker", "", false},
		{"bridge valid reserved node name", "bridge:recorder", "speaker", "speaker", false},
		{"bridge missing original identity", "bridge:edge-2", "", "", false},
		{"bridge synthetic slots", "bridge:edge-2", "audio:slots", "", false},
		{"bridge recorder track", "bridge:edge-2", "recorder", "", false},
		{"bridge nested track", "bridge:edge-2", "bridge:edge-3", "", false},
		{"bridge invalid original identity", "bridge:edge-2", "user/name", "", false},
		{"bridge oversized identity", "bridge:edge-2", strings.Repeat("a", 129), "", false},
		{"audio slots on edge", "audio:slots", "slot:0", "", true},
		{"recorder on origin", "recorder", "speaker", "", false},
		{"recorder on edge", "recorder", "speaker", "", true},
		{"invalid direct identity", "user/name", "speaker", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, allowed := sourceIdentity(tc.fromEdge, "bridge:edge-1", tc.participant, tc.trackName)
			if got != tc.want || allowed != (tc.want != "") {
				t.Fatalf("source = %q, allowed = %v; want %q", got, allowed, tc.want)
			}
		})
	}

	// Edge-1 -> Origin -> Edge-2. Новый bridge использует проверенный trackName,
	// а не identity предыдущего моста; ни один Edge не возвращает его на Origin.
	user, ok := sourceIdentity(true, "bridge:edge-1", "speaker", "camera")
	if !ok {
		t.Fatal("local edge user was excluded")
	}
	atOrigin := publicationOptions(user, &livekit.TrackInfo{Source: livekit.TrackSource_MICROPHONE})
	otherEdgeUser, ok := sourceIdentity(false, "bridge:edge-2", "bridge:edge-1", atOrigin.Name)
	if !ok || otherEdgeUser != "speaker" {
		t.Fatal("another edge lost the original user identity")
	}
	atEdge := publicationOptions(otherEdgeUser, &livekit.TrackInfo{Source: livekit.TrackSource_MICROPHONE, Stream: atOrigin.Stream})
	if atEdge.Name != "speaker" || atEdge.Stream != atOrigin.Stream {
		t.Fatal("second hop changed user identity or stream grouping")
	}
	if _, ok := sourceIdentity(false, "bridge:edge-1", "bridge:edge-1", atOrigin.Name); ok {
		t.Fatal("source returned to its own edge")
	}
	if _, ok := sourceIdentity(true, "bridge:edge-2", "bridge:edge-2", atEdge.Name); ok {
		t.Fatal("relayed source returned to origin")
	}
}

func TestEmptyRoomsDoNotWaitForMediaPayload(t *testing.T) {
	origin, edge := lksdk.NewRoom(nil), lksdk.NewRoom(nil)
	s := &session{
		identity: "bridge:edge-1",
		directions: [2]direction{
			{source: origin, destination: edge},
			{source: edge, destination: origin, fromEdge: true},
		},
		tracks: make(map[trackKey]*relay), subscriptions: make(map[trackKey]subscription),
	}
	if forwarding, err := s.reconcile(); err != nil || !forwarding {
		t.Fatalf("empty rooms cannot become ready: forwarding=%v, err=%v", forwarding, err)
	}
	if !transportsReady(webrtc.PeerConnectionStateConnected, webrtc.PeerConnectionStateConnected) {
		t.Fatal("connected subscriber transports did not allow empty-room readiness")
	}
}

func TestEmptySnapshotRetiresBothRelayDirections(t *testing.T) {
	remotes := connectedRemoteTracks(t)
	origin, edge := lksdk.NewRoom(nil), lksdk.NewRoom(nil)
	s := &session{
		directions: [2]direction{
			{source: origin, destination: edge},
			{source: edge, destination: origin, fromEdge: true},
		},
		tracks: make(map[trackKey]*relay), subscriptions: make(map[trackKey]subscription),
	}
	var retired []*relay
	readers := make(chan struct{}, len(remotes))
	for _, remote := range remotes {
		go func() {
			var buffer rtpbuf.Buffer
			for {
				if err := buffer.Read(remote); err != nil {
					readers <- struct{}{}
					return
				}
			}
		}()
	}
	for i, fromEdge := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		r := &relay{
			ctx: ctx, cancel: cancel, remote: remotes[i],
			local: &localTrack{feedback: &feedbackRouter{targets: make(map[uint32]feedbackTarget)}},
		}
		key := trackKey{fromEdge: fromEdge, sid: "same-sid"}
		s.tracks[key] = r
		s.subscriptions[key] = subscription{}
		retired = append(retired, r)
	}
	if forwarding, err := s.reconcile(); err != nil || !forwarding {
		t.Fatalf("retiring removed sources failed: forwarding=%v, err=%v", forwarding, err)
	}
	for _, r := range retired {
		if r.ctx.Err() == nil || !r.local.stopped.Load() || r.local.lost.Load() {
			t.Fatal("removed source was not intentionally retired")
		}
		// Stop remains safe after both transports have begun disconnecting.
		r.stop()
	}
	if len(s.tracks) != 0 || len(s.subscriptions) != 0 {
		t.Fatal("removed source retained a relay or subscription")
	}
	timeout := time.NewTimer(time.Second)
	defer timeout.Stop()
	for range remotes {
		select {
		case <-readers:
		case <-timeout.C:
			t.Fatal("retiring relay left an RTP reader blocked")
		}
	}
}

// Настоящие RTPReceiver, а не нулевые TrackRemote: stop должен разбудить
// заблокированный Read в обеих сторонах уже установленного соединения.
func connectedRemoteTracks(t *testing.T) [2]*webrtc.TrackRemote {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	var peers [2]*webrtc.PeerConnection
	var locals [2]*webrtc.TrackLocalStaticRTP
	var received [2]chan *webrtc.TrackRemote
	codec := webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2}
	var settings webrtc.SettingEngine
	settings.SetIncludeLoopbackCandidate(true)
	settings.SetIPFilter(func(addr net.IP) bool { return addr.IsLoopback() })
	settings.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
	for i := range peers {
		pc, err := webrtc.NewAPI(webrtc.WithSettingEngine(settings)).NewPeerConnection(webrtc.Configuration{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = pc.Close() })
		peers[i] = pc
		local, err := webrtc.NewTrackLocalStaticRTP(codec, "microphone", "speaker")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pc.AddTrack(local); err != nil {
			t.Fatal(err)
		}
		locals[i] = local
		tracks := make(chan *webrtc.TrackRemote, 1)
		received[i] = tracks
		pc.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) { tracks <- track })
	}
	negotiate := func(from, to *webrtc.PeerConnection, description webrtc.SessionDescription) {
		t.Helper()
		gathered := webrtc.GatheringCompletePromise(from)
		if err := from.SetLocalDescription(description); err != nil {
			t.Fatal(err)
		}
		select {
		case <-gathered:
		case <-ctx.Done():
			t.Fatal("local ICE gathering did not finish")
		}
		if err := to.SetRemoteDescription(*from.LocalDescription()); err != nil {
			t.Fatal(err)
		}
	}
	offer, err := peers[0].CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	negotiate(peers[0], peers[1], offer)
	answer, err := peers[1].CreateAnswer(nil)
	if err != nil {
		t.Fatal(err)
	}
	negotiate(peers[1], peers[0], answer)

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	var remotes [2]*webrtc.TrackRemote
	sequence := uint16(0)
	for remotes[0] == nil || remotes[1] == nil {
		select {
		case remotes[0] = <-received[0]:
		case remotes[1] = <-received[1]:
		case <-ticker.C:
			sequence++
			for _, local := range locals {
				if err := local.WriteRTP(&rtp.Packet{
					Header:  rtp.Header{Version: 2, SequenceNumber: sequence, Timestamp: uint32(sequence) * 480},
					Payload: []byte{0xf8, 0xff, 0xfe},
				}); err != nil {
					t.Fatal(err)
				}
			}
		case <-ctx.Done():
			t.Fatalf("local bidirectional RTP did not arrive: states %v/%v, tracks %t/%t",
				peers[0].ConnectionState(), peers[1].ConnectionState(), remotes[0] != nil, remotes[1] != nil)
		}
	}
	return remotes
}

func TestReconnectRevokesSessionInsteadOfResuming(t *testing.T) {
	for _, reason := range []string{"reconnecting", "disconnected", "moved"} {
		t.Run(reason, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			s := &session{ctx: ctx, cancel: cancel, changed: make(chan struct{}, 1), failures: make(chan error, 1)}
			callbacks := s.callbacks()
			switch reason {
			case "reconnecting":
				callbacks.OnReconnecting()
			case "disconnected":
				callbacks.OnDisconnected()
			case "moved":
				callbacks.OnRoomMoved("other-room", "other-token")
			}
			if ctx.Err() == nil || !errors.Is(s.failure(), errDisconnected) {
				t.Fatal("SDK connection loss did not terminate media session")
			}
			callbacks.OnDisconnected()
			if err := s.failure(); err != nil {
				t.Fatalf("duplicate disconnect replaced first failure: %v", err)
			}
		})
	}
}

func TestIntentionalCancellationDoesNotBecomeDisconnectFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	s := &session{ctx: ctx, cancel: cancel, changed: make(chan struct{}, 1), failures: make(chan error, 1)}
	cancel()
	s.callbacks().OnDisconnected()
	if err := s.failure(); err != nil {
		t.Fatalf("normal cancellation returned a failure: %v", err)
	}
}

func TestUnmuteWaitsForFreshPayloadAndRequestsKeyframe(t *testing.T) {
	requests := 0
	r := &relay{requestKeyframe: func() { requests++ }}
	r.muted.Store(true)
	r.forwarded.Store(true)
	r.setMuted(false)
	if r.muted.Load() || r.forwarded.Load() || requests != 1 {
		t.Fatal("unmute retained stale media readiness or omitted PLI")
	}
	r.setMuted(false)
	if requests != 1 {
		t.Fatal("repeated metadata update generated duplicate PLI")
	}
}

func TestReadEOFWaitsForSignalingUnpublishButNotForever(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ended := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	r := &relay{ctx: ctx, local: &localTrack{}, done: true, doneAt: ended, err: errUpstreamRead}
	r.published.Store(true)
	r.forwarded.Store(true)
	r.local.bound.Store(true)
	if ready, err := r.status(ended.Add(unpublishGrace - time.Nanosecond)); ready || err != nil {
		t.Fatal("RTP EOF preceding signaling unpublish immediately failed or announced stale readiness")
	}
	if ready, err := r.status(ended.Add(unpublishGrace)); ready || err != errUpstreamRead {
		t.Fatal("still-published failed reader was hidden indefinitely")
	}
	cancel()
	if ready, err := r.status(ended.Add(2 * unpublishGrace)); ready || err != nil {
		t.Fatal("intentional track retirement retained media failure")
	}
}

func TestPublicationKeepsSpeakerSourceAndDimensions(t *testing.T) {
	camera := publicationOptions("speaker-a", &livekit.TrackInfo{Source: livekit.TrackSource_CAMERA, Width: 1920, Height: 1080})
	microphone := publicationOptions("speaker-a", &livekit.TrackInfo{Source: livekit.TrackSource_MICROPHONE, Stereo: true, DisableDtx: true})
	screen := publicationOptions("speaker-a", &livekit.TrackInfo{Source: livekit.TrackSource_SCREEN_SHARE, Width: 2560, Height: 1440})
	screenAudio := publicationOptions("speaker-a", &livekit.TrackInfo{Source: livekit.TrackSource_SCREEN_SHARE_AUDIO})
	other := publicationOptions("speaker-b", &livekit.TrackInfo{Source: livekit.TrackSource_CAMERA})
	if camera.Name != "speaker-a" || other.Name != "speaker-b" || screen.Name != "speaker-a" {
		t.Fatal("publication name no longer identifies original speaker")
	}
	if camera.Source != livekit.TrackSource_CAMERA || screen.Source != livekit.TrackSource_SCREEN_SHARE || camera.VideoWidth != 1920 || camera.VideoHeight != 1080 || screen.VideoWidth != 2560 || screen.VideoHeight != 1440 {
		t.Fatal("source or dimensions were not preserved")
	}
	if !microphone.Stereo || !microphone.DisableDTX {
		t.Fatal("Opus publication flags were lost")
	}
	if camera.Stream != microphone.Stream || screen.Stream != screenAudio.Stream || camera.Stream == screen.Stream || camera.Stream == other.Stream {
		t.Fatal("camera/microphone or screen/audio grouped across distinct sources or speakers")
	}
	custom := publicationOptions("speaker-a", &livekit.TrackInfo{Stream: "custom", Source: livekit.TrackSource_CAMERA})
	if custom.Stream != "speaker-a/custom" {
		t.Fatal("explicit upstream stream grouping was lost")
	}
	relayed := publicationOptions("speaker-a", &livekit.TrackInfo{Stream: custom.Stream, Source: livekit.TrackSource_CAMERA})
	if relayed.Stream != custom.Stream {
		t.Fatal("another bridge hop duplicated the user prefix in stream grouping")
	}
}
