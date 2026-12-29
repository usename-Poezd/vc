package rtc

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pion/interceptor"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/audio"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/sfu"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/protocol/livekit"
)

func slotParticipant(t *testing.T, id livekit.ParticipantIdentity, canSubscribe bool) *ParticipantImpl {
	t.Helper()
	p := newParticipantForTestWithOpts(id, &participantOpts{
		permissions:     &livekit.ParticipantPermission{CanSubscribe: canSubscribe},
		protocolVersion: types.CurrentProtocol,
	})
	t.Cleanup(func() {
		_ = p.Close(true, types.ParticipantCloseReasonClientRequestLeave, false)
		<-p.CloseDone()
	})
	return p
}

func TestAudioSlotJoin(t *testing.T) {
	cases := []struct {
		name         string
		identity     livekit.ParticipantIdentity
		canSubscribe bool
		service      bool
		slots        bool
	}{
		{name: "subscriber", identity: "alice", canSubscribe: true, slots: true},
		{name: "no subscription permission", identity: "alice"},
		{name: "one byte identity", identity: "a", canSubscribe: true, slots: true},
		{name: "allowed alphabet", identity: "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-", canSubscribe: true, slots: true},
		{name: "128 byte identity", identity: livekit.ParticipantIdentity(strings.Repeat("a", 128)), canSubscribe: true, slots: true},
		{name: "129 byte identity", identity: livekit.ParticipantIdentity(strings.Repeat("a", 129)), canSubscribe: true},
		{name: "invalid identity character", identity: "alice.name", canSubscribe: true},
		{name: "non ASCII identity", identity: "алиса", canSubscribe: true},
		{name: "bridge", identity: "bridge:mr-2", canSubscribe: true, service: true},
		{name: "one byte bridge suffix", identity: "bridge:a", canSubscribe: true, service: true},
		{name: "128 byte bridge suffix", identity: livekit.ParticipantIdentity("bridge:" + strings.Repeat("a", 128)), canSubscribe: true, service: true},
		{name: "empty bridge suffix", identity: "bridge:", canSubscribe: true},
		{name: "colon in bridge suffix", identity: "bridge:a:b", canSubscribe: true},
		{name: "129 byte bridge suffix", identity: livekit.ParticipantIdentity("bridge:" + strings.Repeat("a", 129)), canSubscribe: true},
		{name: "non ASCII bridge suffix", identity: "bridge:мост", canSubscribe: true},
		{name: "recorder identity without recorder grant", identity: "recorder:x", canSubscribe: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := &slotRoom{router: audio.NewRoom()}
			t.Cleanup(r.router.Close)
			p := slotParticipant(t, tc.identity, tc.canSubscribe)
			require.Equal(t, tc.service, serviceParticipant(p))

			response := &livekit.JoinResponse{}
			require.NoError(t, r.join(p, false, response))
			if !tc.slots {
				require.Empty(t, response.OtherParticipants)
				return
			}

			require.Len(t, response.OtherParticipants, 1)
			publisher := response.OtherParticipants[0]
			require.Equal(t, "audio:slots", publisher.Identity)
			require.NotEmpty(t, publisher.Sid)
			require.Len(t, publisher.Tracks, 5)
			seen := make(map[string]struct{}, 5)
			for i, track := range publisher.Tracks {
				require.NotEmpty(t, track.Sid)
				require.NotContains(t, seen, track.Sid)
				seen[track.Sid] = struct{}{}
				require.Equal(t, "slot:"+strconv.Itoa(i), track.Name)
				require.Equal(t, webrtc.MimeTypeOpus, track.MimeType)
				require.Equal(t, livekit.TrackType_AUDIO, track.Type)
				require.Equal(t, livekit.TrackSource_MICROPHONE, track.Source)
			}
		})
	}
}

// Абонент принимает пакеты после того, как Pion выставил SSRC и payload type.
type slotCapture struct {
	ssrc webrtc.SSRC
	out  chan<- rtp.Packet
}

func (c slotCapture) ID() string                                           { return strconv.Itoa(int(c.ssrc)) }
func (c slotCapture) SSRC() webrtc.SSRC                                    { return c.ssrc }
func (slotCapture) SSRCRetransmission() webrtc.SSRC                        { return 0 }
func (slotCapture) SSRCForwardErrorCorrection() webrtc.SSRC                { return 0 }
func (slotCapture) HeaderExtensions() []webrtc.RTPHeaderExtensionParameter { return nil }
func (slotCapture) RTCPReader() interceptor.RTCPReader                     { return nil }
func (c slotCapture) WriteStream() webrtc.TrackLocalWriter                 { return c }
func (slotCapture) CodecParameters() []webrtc.RTPCodecParameters {
	return []webrtc.RTPCodecParameters{{
		RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2},
		PayloadType:        109,
	}}
}

func (c slotCapture) WriteRTP(h *rtp.Header, payload []byte) (int, error) {
	pkt := rtp.Packet{Header: *h, Payload: payload}
	c.out <- *pkt.Clone()
	return pkt.MarshalSize(), nil
}

func (c slotCapture) Write(data []byte) (int, error) {
	var pkt rtp.Packet
	if err := pkt.Unmarshal(data); err != nil {
		return 0, err
	}
	return c.WriteRTP(&pkt.Header, pkt.Payload)
}

func TestAudioSlotSubscriptions(t *testing.T) {
	r := &slotRoom{router: audio.NewRoom()}
	t.Cleanup(r.router.Close)
	p := slotParticipant(t, "bob", true)
	require.NoError(t, r.join(p, false, &livekit.JoinResponse{}))
	s := sessionFor(p)
	require.NotNil(t, s)
	out := make(chan rtp.Packet, 16)
	for i, track := range s.tracks[:2] {
		ctx := slotCapture{ssrc: webrtc.SSRC(100 + i), out: out}
		_, err := track.Bind(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, track.Unbind(ctx)) })
	}

	a := r.router.AddSource("alice", nil)
	b := r.router.AddSource("carol", nil)
	push := func(src *audio.Source, n uint16) {
		pkt := &rtp.Packet{
			Header:  rtp.Header{Version: 2, SSRC: 1, PayloadType: 111, SequenceNumber: n, Timestamp: uint32(n) * 960},
			Payload: []byte{0xf8, 1, 2, byte(n)},
		}
		src.Push(pkt, 0, uint64(n), uint64(pkt.Timestamp), 1)
	}
	receive := func(ssrc uint32, n byte) rtp.Packet {
		t.Helper()
		select {
		case pkt := <-out:
			require.Equal(t, ssrc, pkt.SSRC)
			require.Equal(t, uint8(109), pkt.PayloadType)
			require.Equal(t, []byte{0xf8, 1, 2, n}, pkt.Payload)
			return pkt
		case <-time.After(2 * time.Second):
			t.Fatalf("no packet %d on SSRC %d", n, ssrc)
			return rtp.Packet{}
		}
	}

	// Дожидаемся назначения обоих авторов, не полагаясь на длительность тика.
	assigned := make(chan struct{}, 1)
	observer := r.router.AddListener("observer", nil, func(users [audio.SlotCount]string) {
		if users[0] == "alice" && users[1] == "carol" {
			select {
			case assigned <- struct{}{}:
			default:
			}
		}
	})
	observer.Refresh()
	push(a, 1)
	push(b, 1)
	select {
	case <-assigned:
	case <-time.After(2 * time.Second):
		t.Fatal("speakers not assigned")
	}
	observer.Close()

	// Пакет второго слота подтверждает, что очередь прошла первый.
	first := livekit.TrackID(s.publisher.Tracks[0].Sid)
	second := livekit.TrackID(s.publisher.Tracks[1].Sid)
	p.SubscribeToTrack(second, false)
	push(a, 2)
	push(b, 2)
	receive(101, 2)

	p.SubscribeToTrack(first, false)
	push(a, 3)
	before := receive(100, 3)
	p.UpdateSubscribedTrackSettings(first, &livekit.UpdateTrackSettings{Disabled: true})
	push(a, 4)
	push(b, 3)
	receive(101, 3)
	p.UnsubscribeFromTrack(first)
	p.UpdateSubscribedTrackSettings(first, &livekit.UpdateTrackSettings{})
	push(a, 5)
	push(b, 4)
	receive(101, 4)

	require.NoError(t, (&Room{}).onSyncState(p, &livekit.SyncState{
		Subscription: &livekit.UpdateSubscription{
			Subscribe: true, TrackSids: []string{string(second)},
			ParticipantTracks: []*livekit.ParticipantTracks{{ParticipantSid: s.publisher.Sid, TrackSids: []string{string(first)}}},
		},
		TrackSidsDisabled: []string{string(second)},
	}))
	push(b, 5)
	push(a, 6)
	after := receive(100, 6)
	require.True(t, after.Marker)
	require.Equal(t, before.SequenceNumber+1, after.SequenceNumber)
	require.GreaterOrEqual(t, after.Timestamp-before.Timestamp, uint32(960))

	reports, chunks := s.reports()
	require.Len(t, reports, 2)
	require.Len(t, chunks, 2)
	sr := reports[0].(*rtcp.SenderReport)
	require.Equal(t, after.SSRC, sr.SSRC)
	require.Equal(t, uint32(2), sr.PacketCount)
	require.Equal(t, sr.SSRC, chunks[0].Source)
}

func TestAudioSlotBridgeRepublish(t *testing.T) {
	r := &slotRoom{router: audio.NewRoom()}
	t.Cleanup(r.router.Close)
	bridge := slotParticipant(t, "bridge:remote", true)
	receiver := addRecvonlyAudioTransceiver(t, bridge).Receiver()
	publish := func() (*MediaTrack, *sfu.WebRTCReceiver) {
		info := &livekit.TrackInfo{
			Sid: "TR_mic", Name: "alice", Type: livekit.TrackType_AUDIO,
			Source: livekit.TrackSource_MICROPHONE, MimeType: webrtc.MimeTypeOpus,
		}
		mt := NewMediaTrack(MediaTrackParams{
			ParticipantID: bridge.ID, ParticipantIdentity: bridge.Identity(),
			Logger: bridge.GetLogger(), TelemetryListener: bridge.GetTelemetryListener,
		}, info)
		r.publish(bridge, mt) // Уведомление о миграции пришло до появления Opus.
		wr := sfu.NewWebRTCReceiver(receiver, newUnboundAudioTrack(t, receiver), info,
			bridge.GetLogger(), nil, sfu.StreamTrackerManagerConfig{})
		t.Cleanup(func() { wr.Close("test", false) })
		t.Cleanup(func() { mt.Close(false) })
		mt.SetupReceiver(wr, 0, "")
		r.publish(bridge, mt)
		return mt, wr
	}

	old, _ := publish()
	current, wr := publish()
	old.SetMuted(true)
	r.publish(bridge, old)
	old.Close(false) // SID совпадает, но mute и закрытие относятся к старому микрофону.

	maps := make(chan [audio.SlotCount]string, 8)
	listener := r.router.AddListener("bob", nil, func(m [audio.SlotCount]string) { maps <- m })
	listener.Refresh()
	tap := wr.AudioTap.Load()
	require.NotNil(t, tap)
	r.publish(bridge, current) // Повторное уведомление не должно отключить уже работающий AudioTap.
	(*tap)(&buffer.ExtPacket{
		Packet: &rtp.Packet{
			Header:  rtp.Header{Version: 2, SSRC: 1, PayloadType: 111, SequenceNumber: 1, Timestamp: 960},
			Payload: []byte{0xf8, 1, 2, 3},
		},
		ExtSequenceNumber: 1, ExtTimestamp: 960, StreamGeneration: 1,
	})
	timeout := time.After(2 * time.Second)
	for {
		select {
		case m := <-maps:
			if m == [audio.SlotCount]string{"alice"} {
				return
			}
		case <-timeout:
			t.Fatal("republished Bridge microphone did not reach the listener as alice")
		}
	}
}
