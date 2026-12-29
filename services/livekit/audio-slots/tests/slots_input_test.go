package rtc

import (
	"sync"
	"testing"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/sfu"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/protocol/livekit"
)

// Используем буфер и приёмник SFU, а не processPacket с выдуманными поколениями.
type slotInputPublication struct {
	track    *MediaTrack
	receiver *sfu.WebRTCReceiver
	buffer   *buffer.Buffer
	codec    webrtc.RTPCodecParameters
}

func newSlotInputPublication(t *testing.T, r *room, p *ParticipantImpl, receiver *webrtc.RTPReceiver, sid, name string) *slotInputPublication {
	t.Helper()
	info := &livekit.TrackInfo{
		Sid: sid, Name: name, Type: livekit.TrackType_AUDIO,
		Source: livekit.TrackSource_MICROPHONE, MimeType: webrtc.MimeTypeOpus,
	}
	mt := NewMediaTrack(MediaTrackParams{
		ParticipantID: p.ID, ParticipantIdentity: p.Identity(),
		Logger: p.GetLogger(), TelemetryListener: p.GetTelemetryListener,
	}, info)
	t.Cleanup(func() { mt.Close(false) })

	// Миграция может повторно уведомить комнату до появления приёмника Opus.
	r.publish(p, mt)
	r.publish(p, mt)
	remote := newUnboundAudioTrack(t, receiver)
	wr := sfu.NewWebRTCReceiver(receiver, remote, info, p.GetLogger(), nil, sfu.StreamTrackerManagerConfig{})
	t.Cleanup(func() { wr.Close("test", true) })
	buff := buffer.NewBuffer(uint32(remote.SSRC()), 500, 200)
	buff.SetLogger(p.GetLogger())
	t.Cleanup(func() { _ = buff.Close() })
	params := receiver.GetParameters()
	params.Codecs = []webrtc.RTPCodecParameters{remote.Codec()}
	require.NoError(t, buff.Bind(params, remote.Codec().RTPCodecCapability, 0))
	require.NoError(t, wr.AddUpTrack(remote, buff))
	mt.SetupReceiver(wr, 0, "")
	r.publish(p, mt)
	return &slotInputPublication{track: mt, receiver: wr, buffer: buff, codec: remote.Codec()}
}

func (p *slotInputPublication) write(t *testing.T, seq uint16, timestamp uint32, payload []byte) {
	t.Helper()
	pkt := &rtp.Packet{
		Header: rtp.Header{
			Version: 2, SSRC: 1, PayloadType: uint8(p.codec.PayloadType),
			SequenceNumber: seq, Timestamp: timestamp,
		},
		Payload: payload,
	}
	data, err := pkt.Marshal()
	require.NoError(t, err)
	_, err = p.buffer.Write(data)
	require.NoError(t, err)
}

func (p *slotInputPublication) packet(t *testing.T, seq uint16, tag byte) {
	t.Helper()
	p.write(t, seq, uint32(seq)*960, []byte{0xf8, 1, 2, tag})
}

type slotInputTapPacket struct {
	sequence, stream uint64
	arrival          int64
	late             bool
}

// Сохраняем только метаданные: данные RTP принадлежат AudioTap.
func observeSlotInputTap(t *testing.T, wr *sfu.WebRTCReceiver) (<-chan slotInputTapPacket, func()) {
	t.Helper()
	original := wr.AudioTap.Load()
	require.NotNil(t, original)
	seen := make(chan slotInputTapPacket, 32)
	tap := func(pkt *buffer.ExtPacket) {
		(*original)(pkt)
		seen <- slotInputTapPacket{
			sequence: pkt.ExtSequenceNumber, stream: pkt.StreamGeneration,
			arrival: pkt.Arrival, late: pkt.IsOutOfOrder,
		}
	}
	wr.AudioTap.Store(&tap)
	restore := func() { wr.AudioTap.CompareAndSwap(&tap, original) }
	t.Cleanup(restore)
	return seen, restore
}

func slotInputListener(t *testing.T, r *room) (*ParticipantImpl, <-chan rtp.Packet) {
	t.Helper()
	p := slotParticipant(t, "bob", true)
	require.NoError(t, r.join(p, &livekit.JoinResponse{}))
	packets := make(chan rtp.Packet, 32)
	bindSlot(t, r.outputs[p][0], 100, packets)
	return p, packets
}

func slotCurrentInput(t *testing.T, r *room, author string) *input {
	t.Helper()
	return r.inputs[author]
}

type slotInputSpeech struct {
	onset, lastVoice, lastPacket time.Time
	score                        float64
}

func slotSpeech(in *input) slotInputSpeech {
	in.voice.mu.Lock()
	defer in.voice.mu.Unlock()
	return slotInputSpeech{
		onset: in.voice.onset, lastVoice: in.voice.lastVoice,
		lastPacket: in.voice.lastPacket, score: in.voice.score,
	}
}

func TestAudioSlotInputArrivalLateAndInvalidPackets(t *testing.T) {
	var in input
	at := time.Unix(42, 123)
	pkt := testPacket(17, 100, 'a')
	pkt.Arrival = at.UnixNano()
	duration, ok := in.accept(pkt, 0)
	require.True(t, ok)
	require.Equal(t, uint32(960), duration)
	require.Equal(t, at, in.voice.onset)
	require.Equal(t, at, in.voice.lastVoice)
	require.Equal(t, at, in.voice.lastPacket)
	require.Equal(t, float64(87), in.voice.score)

	// Поздняя речь передаётся, но не продлевает speechHold.
	late := testPacket(17, 99, 'b')
	late.Arrival = at.Add(time.Second).UnixNano()
	late.IsOutOfOrder = true
	duration, ok = in.accept(late, 0)
	require.True(t, ok)
	require.Equal(t, uint32(960), duration)
	require.Equal(t, at, in.voice.lastVoice)
	require.Equal(t, at, in.voice.lastPacket)
	require.Equal(t, float64(87), in.voice.score)

	for _, invalid := range []*buffer.ExtPacket{
		nil,
		{},
		{Packet: &rtp.Packet{}},
		{Packet: &rtp.Packet{Header: rtp.Header{PayloadType: 13}, Payload: []byte{0xf8, 1, 2, 3}}},
		{Packet: &rtp.Packet{Payload: []byte{0xfb, 0}}},
	} {
		_, ok := in.accept(invalid, 0)
		require.False(t, ok)
	}
	require.Equal(t, at, in.voice.lastPacket)
}

func TestAudioSlotVoiceAttackReleaseHold(t *testing.T) {
	var in input
	at := time.Unix(50, 0)
	accept := func(dt time.Duration, level byte, payload []byte) {
		t.Helper()
		pkt := testPacket(1, uint64(dt/time.Millisecond)+1, 'v')
		pkt.Arrival = at.Add(dt).UnixNano()
		pkt.Packet.Payload = payload
		require.NoError(t, pkt.Packet.SetExtension(1, []byte{level}))
		_, ok := in.accept(pkt, 1)
		require.True(t, ok)
	}
	voice := []byte{0xf8, 1, 2, 3}
	accept(0, 60, voice)
	require.Equal(t, float64(67), in.voice.score)
	accept(40*time.Millisecond, 20, voice)
	require.InDelta(t, 87, in.voice.score, 0.00001)
	// Бит V не превращает Opus DTX в речь.
	accept(80*time.Millisecond, 0x80|20, []byte{0xf8, 0xff, 0xfe})
	require.InDelta(t, 69.6, in.voice.score, 0.00001)
	require.Equal(t, at.Add(40*time.Millisecond), in.voice.lastVoice)

	in.voice.priority, in.voice.waitSince = 6, at
	accept(40*time.Millisecond+speechHold, 65, voice)
	require.Equal(t, at.Add(40*time.Millisecond+speechHold), in.voice.onset)
	require.Equal(t, float64(62), in.voice.score)
	require.Equal(t, 6, in.voice.priority)
	require.Equal(t, at, in.voice.waitSince)

	accept(time.Second, 66, voice)
	require.Equal(t, at.Add(40*time.Millisecond+speechHold), in.voice.lastVoice, "above the dBov threshold does not refresh speech")
	accept(time.Second+20*time.Millisecond, 0x80|65, voice)
	require.Equal(t, float64(62), in.voice.score, "the V bit does not suppress audible Opus")
}

func TestAudioSlotReceiverLateDuplicateAndNextSplice(t *testing.T) {
	r := testRoom(t)
	listener, packets := slotInputListener(t, r)
	alice := slotParticipant(t, "alice", true)
	pub := newSlotInputPublication(t, r, alice, addRecvonlyAudioTransceiver(t, alice).Receiver(), "TR_alice", "ignored-local-name")
	seen, _ := observeSlotInputTap(t, pub.receiver)
	in := slotCurrentInput(t, r, "alice")
	require.NotNil(t, in)
	pub.packet(t, 100, 'a')
	first := receive(t, seen)
	require.False(t, first.late)
	waitRoutes(t, r, in)

	pub.packet(t, 101, 'b')
	got := receive(t, packets)
	require.Equal(t, uint16(0), got.SequenceNumber)
	require.Equal(t, uint32(0), got.Timestamp)
	receive(t, seen)
	pub.packet(t, 103, 'd')
	got = receive(t, packets)
	require.Equal(t, uint16(2), got.SequenceNumber)
	require.Equal(t, uint32(1920), got.Timestamp)
	ordered := receive(t, seen)
	speech := slotSpeech(in)

	// Поздний пакет Opus 60 мс не меняет длительность стыка 20 мс.
	pub.write(t, 102, 102*960, []byte{0x18, 1, 2, 'c'})
	got = receive(t, packets)
	require.Equal(t, byte('c'), got.Payload[3])
	require.Equal(t, uint16(1), got.SequenceNumber)
	require.Equal(t, uint32(960), got.Timestamp)
	require.False(t, got.Marker)
	late := receive(t, seen)
	require.True(t, late.late)
	require.Equal(t, ordered.stream, late.stream)
	require.Equal(t, speech, slotSpeech(in))
	out := r.outputs[listener][0]
	out.clock.mu.Lock()
	lastSeq, lastTS, lastAt, duration := out.clock.lastSeq, out.clock.lastTS, out.clock.lastAt, out.clock.duration
	out.clock.mu.Unlock()
	require.Equal(t, uint64(2), lastSeq)
	require.Equal(t, uint64(1920), lastTS)
	require.Equal(t, ordered.arrival, lastAt)
	require.Equal(t, uint32(960), duration)

	// Буфер SFU отсекает дубликаты до AudioTap.
	pub.packet(t, 102, 'x')
	pub.packet(t, 104, 'e')
	got = receive(t, packets)
	require.Equal(t, byte('e'), got.Payload[3])
	require.Equal(t, uint16(3), got.SequenceNumber)
	require.Equal(t, uint32(2880), got.Timestamp)
	ordered = receive(t, seen)
	require.Equal(t, uint64(104), ordered.sequence)
	empty(t, packets)
	empty(t, seen)

	pub.track.SetMuted(true)
	r.publish(alice, pub.track)
	carl := slotParticipant(t, "carl", true)
	next := newSlotInputPublication(t, r, carl, addRecvonlyAudioTransceiver(t, carl).Receiver(), "TR_carl", "alice")
	nextSeen, _ := observeSlotInputTap(t, next.receiver)
	next.packet(t, 10, 'f')
	receive(t, nextSeen)
	waitRoutes(t, r, slotCurrentInput(t, r, "carl"))
	next.packet(t, 11, 'g')
	got = receive(t, packets)
	splice := receive(t, nextSeen)
	require.NotEqual(t, ordered.stream, splice.stream)
	require.Equal(t, byte('g'), got.Payload[3])
	require.Equal(t, uint16(4), got.SequenceNumber)
	gap := time.Duration(splice.arrival - ordered.arrival)
	samples := uint64(gap/time.Second)*48000 + uint64(gap%time.Second)*48000/uint64(time.Second)
	require.Equal(t, uint32(2880+max(uint64(960), samples)), got.Timestamp)
	require.True(t, got.Marker)
}

type slotRestartBuffer struct {
	*buffer.Buffer
	marked chan struct{}
}

func (b *slotRestartBuffer) MarkForRestartStream(reason string) {
	b.Buffer.MarkForRestartStream(reason)
	b.marked <- struct{}{}
}

func TestAudioSlotReceiverRestartWaitsForTapAndFlushesQueuedPackets(t *testing.T) {
	r := testRoom(t)
	_, packets := slotInputListener(t, r)
	alice := slotParticipant(t, "alice", true)
	pub := newSlotInputPublication(t, r, alice, addRecvonlyAudioTransceiver(t, alice).Receiver(), "TR_restart", "mic")
	seen, _ := observeSlotInputTap(t, pub.receiver)
	pub.packet(t, 5000, 'a')
	first := receive(t, seen)
	waitRoutes(t, r, slotCurrentInput(t, r, "alice"))
	pub.packet(t, 5001, 'b')
	before := receive(t, packets)
	receive(t, seen)
	in := slotCurrentInput(t, r, "alice")
	require.NotEmpty(t, (*r.routing.Load())[in])

	// Канал отмечает завершение фазы 3 настоящего перезапуска.
	marked := make(chan struct{}, 1)
	pub.receiver.AddBuffer(&slotRestartBuffer{Buffer: pub.buffer, marked: marked}, 0)
	original := pub.receiver.AudioTap.Load()
	entered, release := make(chan struct{}, 1), make(chan struct{})
	unblockTap := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblockTap)
	tap := func(pkt *buffer.ExtPacket) {
		(*original)(pkt)
		if pkt.ExtSequenceNumber == 5002 {
			entered <- struct{}{}
			<-release
		}
	}
	pub.receiver.AudioTap.Store(&tap)
	restoreTap := func() { pub.receiver.AudioTap.CompareAndSwap(&tap, original) }
	t.Cleanup(restoreTap)
	pub.packet(t, 5002, 'c')
	receive(t, entered)
	last := receive(t, packets)
	require.Equal(t, before.SequenceNumber+1, last.SequenceNumber)
	receive(t, seen)
	pub.packet(t, 5003, 'x') // Ждёт завершения предыдущего AudioTap.
	restarted := make(chan struct{}, 1)
	go func() {
		pub.receiver.Restart("test")
		restarted <- struct{}{}
	}()
	receive(t, marked)
	select {
	case <-restarted:
		t.Fatal("receiver restart returned while its old AudioTap was running")
	default:
	}
	unblockTap()
	receive(t, restarted)
	restoreTap()
	pub.packet(t, 1, 'd')
	after := receive(t, packets)
	current := receive(t, seen)
	require.Equal(t, byte('d'), after.Payload[3], "the old queued packet must not escape the restart")
	require.NotEqual(t, first.stream, current.stream)
	require.Equal(t, uint64(1), current.sequence)
	require.Equal(t, last.SequenceNumber+1, after.SequenceNumber)
	require.Greater(t, after.Timestamp, last.Timestamp)
	require.True(t, after.Marker)
	require.NotEmpty(t, (*r.routing.Load())[in])
	require.Same(t, in, slotCurrentInput(t, r, "alice"))
	empty(t, packets)
	empty(t, seen)
}

func TestAudioSlotBridgeRepublish(t *testing.T) {
	r := testRoom(t)
	_, packets := slotInputListener(t, r)
	bridge := slotParticipant(t, "bridge:remote", true)
	receiver := addRecvonlyAudioTransceiver(t, bridge).Receiver()
	old := newSlotInputPublication(t, r, bridge, receiver, "TR_mic", "alice")
	oldSeen, restoreOld := observeSlotInputTap(t, old.receiver)
	oldInput := slotCurrentInput(t, r, "alice")
	require.Same(t, old.track, oldInput.track)
	old.packet(t, 100, 'a')
	receive(t, oldSeen)
	waitRoutes(t, r, oldInput)
	old.packet(t, 101, 'b')
	before := receive(t, packets)
	receive(t, oldSeen)

	current := newSlotInputPublication(t, r, bridge, receiver, "TR_mic", "alice")
	currentSeen, restoreCurrent := observeSlotInputTap(t, current.receiver)
	currentInput := slotCurrentInput(t, r, "alice")
	require.NotSame(t, oldInput, currentInput)
	require.Same(t, current.track, currentInput.track)

	// Старые уведомления, включая приглушение, не возвращают заменённую публикацию.
	r.publish(bridge, old.track)
	require.Same(t, currentInput, slotCurrentInput(t, r, "alice"))
	old.packet(t, 102, 'x')
	receive(t, oldSeen)
	empty(t, packets)
	old.track.SetMuted(true)
	r.publish(bridge, old.track)
	require.Same(t, currentInput, slotCurrentInput(t, r, "alice"))
	restoreOld()
	old.track.Close(false)
	require.Nil(t, old.receiver.AudioTap.Load())
	require.Same(t, currentInput, slotCurrentInput(t, r, "alice"))
	current.packet(t, 1, 'c')
	receive(t, currentSeen)
	waitRoutes(t, r, currentInput)
	current.packet(t, 2, 'd')
	after := receive(t, packets)
	receive(t, currentSeen)
	require.Equal(t, byte('d'), after.Payload[3])
	require.Equal(t, before.SequenceNumber+1, after.SequenceNumber)
	require.True(t, after.Marker)

	// Повторные уведомления сохраняют AudioTap и оценку голоса.
	tap := current.receiver.AudioTap.Load()
	speech := slotSpeech(currentInput)
	for range 3 {
		r.publish(bridge, current.track)
	}
	require.Same(t, tap, current.receiver.AudioTap.Load())
	require.Same(t, currentInput, slotCurrentInput(t, r, "alice"))
	require.Equal(t, speech, slotSpeech(currentInput))
	current.packet(t, 3, 'e')
	got := receive(t, packets)
	receive(t, currentSeen)
	require.Equal(t, byte('e'), got.Payload[3])
	require.Equal(t, after.SequenceNumber+1, got.SequenceNumber)
	require.False(t, got.Marker)

	restoreCurrent()
	current.track.Close(false)
	require.Nil(t, current.receiver.AudioTap.Load())
	require.Nil(t, slotCurrentInput(t, r, "alice"))
	require.Empty(t, *r.routing.Load())
	require.Empty(t, *r.routing.Load())
	empty(t, packets)
}

func TestAudioSlotLocalPublicationWinsBridge(t *testing.T) {
	for _, localFirst := range []bool{false, true} {
		name := "bridge first"
		if localFirst {
			name = "local first"
		}
		t.Run(name, func(t *testing.T) {
			r := testRoom(t)
			_, packets := slotInputListener(t, r)
			local := slotParticipant(t, "alice", true)
			bridge := slotParticipant(t, "bridge:remote", true)
			localReceiver := addRecvonlyAudioTransceiver(t, local).Receiver()
			bridgeReceiver := addRecvonlyAudioTransceiver(t, bridge).Receiver()
			var localPub, bridgePub *slotInputPublication
			publishLocal := func() {
				localPub = newSlotInputPublication(t, r, local, localReceiver, "TR_local", "not-the-author")
			}
			publishBridge := func() {
				bridgePub = newSlotInputPublication(t, r, bridge, bridgeReceiver, "TR_bridge", "alice")
			}
			if localFirst {
				publishLocal()
				publishBridge()
			} else {
				publishBridge()
				publishLocal()
			}
			in := slotCurrentInput(t, r, "alice")
			require.NotNil(t, in)
			require.Same(t, localPub.track, in.track)
			require.Nil(t, slotCurrentInput(t, r, "not-the-author"))
			for range 3 {
				r.publish(bridge, bridgePub.track)
			}
			require.Same(t, in, slotCurrentInput(t, r, "alice"))
			// Другая публикация моста тоже не вытесняет локальный звук автора.
			replacement := newSlotInputPublication(t, r, bridge, bridgeReceiver, "TR_bridge_new", "alice")
			require.Same(t, in, slotCurrentInput(t, r, "alice"))
			replacement.track.Close(false)
			bridgePub.track.Close(false)
			require.Same(t, in, slotCurrentInput(t, r, "alice"))

			// Один мост может независимо передавать звук другого автора.
			remote := newSlotInputPublication(t, r, bridge, bridgeReceiver, "TR_remote", "carol")
			require.Same(t, remote.track, slotCurrentInput(t, r, "carol").track)
			seen, _ := observeSlotInputTap(t, localPub.receiver)
			localPub.packet(t, 1, 'a')
			receive(t, seen)
			waitRoutes(t, r, in)
			localPub.packet(t, 2, 'l')
			got := receive(t, packets)
			receive(t, seen)
			require.Equal(t, byte('l'), got.Payload[3])
			require.NotEmpty(t, (*r.routing.Load())[in])
		})
	}
}

func TestAudioSlotMuteRequiresFreshSpeech(t *testing.T) {
	r := testRoom(t)
	_, packets := slotInputListener(t, r)
	alice := slotParticipant(t, "alice", true)
	pub := newSlotInputPublication(t, r, alice, addRecvonlyAudioTransceiver(t, alice).Receiver(), "TR_mute", "mic")
	seen, _ := observeSlotInputTap(t, pub.receiver)
	in := slotCurrentInput(t, r, "alice")
	pub.packet(t, 1, 'a')
	receive(t, seen)
	waitRoutes(t, r, in)
	pub.packet(t, 2, 'b')
	before := receive(t, packets)
	receive(t, seen)
	tap := pub.receiver.AudioTap.Load()

	pub.track.SetMuted(true)
	r.publish(alice, pub.track)
	pub.packet(t, 3, 'm')
	receive(t, seen)
	require.Equal(t, slotInputSpeech{}, slotSpeech(in))
	empty(t, packets)
	require.Empty(t, *r.routing.Load())

	pub.track.SetMuted(false)
	r.publish(alice, pub.track)
	require.Same(t, tap, pub.receiver.AudioTap.Load())
	require.Same(t, in, slotCurrentInput(t, r, "alice"))
	require.Empty(t, *r.routing.Load())
	pub.packet(t, 4, 'c')
	receive(t, seen)
	waitRoutes(t, r, in)
	pub.packet(t, 5, 'u')
	after := receive(t, packets)
	receive(t, seen)
	require.Equal(t, byte('u'), after.Payload[3])
	require.Equal(t, before.SequenceNumber+3, after.SequenceNumber)
	require.Equal(t, before.Timestamp+3*960, after.Timestamp)
}

func TestAudioSlotMuteSerializesInflightScoring(t *testing.T) {
	r := testRoom(t)
	alice := slotParticipant(t, "alice", true)
	pub := newSlotInputPublication(t, r, alice, addRecvonlyAudioTransceiver(t, alice).Receiver(), "TR_inflight", "mic")
	in := slotCurrentInput(t, r, "alice")
	in.voice.mu.Lock()
	accepted := make(chan bool, 1)
	go func() {
		_, ok := in.accept(testPacket(1, 1, 'a'), 0)
		accepted <- ok
	}()
	pub.track.SetMuted(true)
	reset := make(chan struct{}, 1)
	go func() {
		r.publish(alice, pub.track)
		reset <- struct{}{}
	}()
	in.voice.mu.Unlock()
	require.False(t, receive(t, accepted))
	receive(t, reset)
	require.Equal(t, slotInputSpeech{}, slotSpeech(in))
}

func TestAudioSlotConcurrentVoiceScoringAndReset(t *testing.T) {
	r := testRoom(t)
	_, packets := slotInputListener(t, r)
	alice := slotParticipant(t, "alice", true)
	pub := newSlotInputPublication(t, r, alice, addRecvonlyAudioTransceiver(t, alice).Receiver(), "TR_concurrent", "mic")
	in := slotCurrentInput(t, r, "alice")
	start := make(chan struct{})
	var writers sync.WaitGroup
	writers.Go(func() {
		<-start
		for i := range 256 {
			in.accept(testPacket(1, uint64(i+1), 'a'), 0)
		}
	})
	writers.Go(func() {
		<-start
		for range 64 {
			pub.track.SetMuted(true)
			r.publish(alice, pub.track)
			pub.track.SetMuted(false)
			r.publish(alice, pub.track)
		}
	})
	close(start)
	writers.Wait()
	pub.track.SetMuted(true)
	r.publish(alice, pub.track)
	require.Equal(t, slotInputSpeech{}, slotSpeech(in))
	require.Empty(t, *r.routing.Load())
	pub.track.SetMuted(false)
	r.publish(alice, pub.track)
	seen, _ := observeSlotInputTap(t, pub.receiver)
	pub.packet(t, 300, 'a')
	receive(t, seen)
	waitRoutes(t, r, in)
	pub.packet(t, 301, 'z')
	require.Equal(t, byte('z'), receive(t, packets).Payload[3])
	receive(t, seen)
	empty(t, packets)
}

func TestOpusFramingPaddingAndEmptyFrames(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload []byte
		samples uint32
		voiced  bool
		valid   bool
	}{
		{"empty 20 ms frame", []byte{0xf8}, 960, false, true},
		{"empty CBR frames", []byte{0xf9}, 1920, false, true},
		{"empty VBR frames", []byte{0xfa, 0}, 1920, false, true},
		{"zero padding with voiced frame", []byte{0xfb, 0x41, 0, 1, 2, 3}, 960, true, true},
		{"padding is not speech", []byte{0xfb, 0x41, 3, 0xff, 0xff, 0xff}, 960, false, true},
		{"VBR voiced first frame", []byte{0xfa, 3, 1, 2, 3}, 1920, true, true},
		{"VBR voiced last frame", []byte{0xfa, 0, 1, 2, 3}, 1920, true, true},
		{"oversized VBR last frame", append([]byte{0xfa, 0}, make([]byte, 1276)...), 0, false, false},
		{"oversized CBR frames", append([]byte{0xf9}, make([]byte, 2552)...), 0, false, false},
		{"VBR lengths exceed body", []byte{0xfb, 0x83, 3, 3, 1, 2, 3, 4, 5}, 0, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			samples, voiced, valid := opusInfo(tc.payload)
			require.Equal(t, tc.valid, valid)
			if valid {
				require.Equal(t, tc.samples, samples)
				require.Equal(t, tc.voiced, voiced)
			}
		})
	}
}

// Canonical author identity comes from a trusted Bridge track name, not
// the Bridge's own identity. The real receiver must never deliver self-audio.
func TestAudioSlotBridgeNeverDeliversOwnMic(t *testing.T) {
	r := testRoom(t)
	_, bobPackets := slotInputListener(t, r)
	alice := slotParticipant(t, "alice", true)
	require.NoError(t, r.join(alice, &livekit.JoinResponse{}))
	alicePackets := make(chan rtp.Packet, 8)
	for i, out := range r.outputs[alice] {
		bindSlot(t, out, webrtc.SSRC(200+i), alicePackets)
	}
	bridge := slotParticipant(t, "bridge:remote", true)
	pub := newSlotInputPublication(t, r, bridge, addRecvonlyAudioTransceiver(t, bridge).Receiver(), "TR_alice", "alice")
	seen, _ := observeSlotInputTap(t, pub.receiver)
	pub.packet(t, 100, 'a')
	receive(t, seen)
	waitRoutes(t, r, slotCurrentInput(t, r, "alice"))
	pub.packet(t, 101, 'b')
	require.Equal(t, byte('b'), receive(t, bobPackets).Payload[3])
	receive(t, seen)
	empty(t, alicePackets)
}
