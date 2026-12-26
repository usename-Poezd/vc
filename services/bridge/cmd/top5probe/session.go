package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/livekit/protocol/livekit"
	lk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
)

const audioLevelURI = "urn:ietf:params:rtp-hdrext:ssrc-audio-level"

type markedTrack struct {
	*webrtc.TrackLocalStaticRTP
	levelID atomic.Uint32
}

func (t *markedTrack) Bind(ctx webrtc.TrackLocalContext) (webrtc.RTPCodecParameters, error) {
	for _, ext := range ctx.HeaderExtensions() {
		if ext.URI == audioLevelURI {
			t.levelID.Store(uint32(ext.ID))
		}
	}
	return t.TrackLocalStaticRTP.Bind(ctx)
}

type client struct {
	p                        *probe
	index                    int
	node, endpoint, identity string
	main                     *lk.Room
	track                    *markedTrack
	recorder                 bool
	mu                       sync.Mutex
	stats                    *statistics
	mapSources               [5]string
	mismatchAt               [5]time.Time
	mismatchSource           [5]int
	slotsSeen                [5]bool
	slotSID                  [5]string
	slotSSRC                 [5]uint32
	seen                     []packetHistory
	totals                   []uint64
	lastBurst                []uint32
	burstSeen                []bool
	last                     [5]lastPacket
	closed                   atomic.Bool
}

type packetHistory struct {
	max     uint32
	bits    uint64
	started bool
}

// A 64-packet sliding bitmap distinguishes duplicates from ordered jitter
// release and ordinary reordering without an unbounded packet registry.
func (h *packetHistory) accept(seq uint32) (duplicate, stale bool) {
	if !h.started {
		h.started, h.max, h.bits = true, seq, 1
		return false, false
	}
	d := int32(seq - h.max)
	if d > 0 {
		if d >= 64 {
			h.bits = 1
		} else {
			h.bits = h.bits<<uint(d) | 1
		}
		h.max = seq
		return false, false
	}
	back := uint32(h.max - seq)
	if back >= 64 {
		return false, true
	}
	bit := uint64(1) << back
	duplicate = h.bits&bit != 0
	h.bits |= bit
	return duplicate, false
}

type lastPacket struct {
	source int
	seq    uint32
	at     time.Time
	valid  bool
}

func (p *probe) newClient(index int, recorder bool) *client {
	c := &client{p: p, index: index, recorder: recorder, identity: userID(index), stats: newStatistics(p.o.n), seen: make([]packetHistory, p.o.n), totals: make([]uint64, p.o.n), lastBurst: make([]uint32, p.o.n), burstSeen: make([]bool, p.o.n)}
	c.node, c.endpoint = p.o.originNode, p.o.origin
	if !recorder && index%2 == 1 {
		c.node, c.endpoint = p.o.edgeNode, p.o.edge
	}
	if recorder {
		c.identity = "recorder:probe"
	}
	return c
}
func (p *probe) joinUser(index int) (_ *client, err error) {
	c := p.newClient(index, false)
	defer func() {
		if err != nil {
			c.close()
		}
	}()
	c.main, err = c.join(p.o.meeting, true, true, false, true)
	if err != nil {
		return nil, err
	}
	codec := webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2, SDPFmtpLine: "minptime=10;useinbandfec=1"}
	track, err := webrtc.NewTrackLocalStaticRTP(codec, c.identity, c.identity)
	if err != nil {
		return nil, err
	}
	c.track = &markedTrack{TrackLocalStaticRTP: track}
	if _, err = c.main.LocalParticipant.PublishTrack(c.track, &lk.TrackPublicationOptions{Name: c.identity, Stream: c.identity, Source: livekit.TrackSource_MICROPHONE}); err != nil {
		return nil, err
	}
	return c, nil
}
func (p *probe) joinRecorder() (_ *client, err error) {
	c := p.newClient(-1, true)
	defer func() {
		if err != nil {
			c.close()
		}
	}()
	c.main, err = c.join(p.o.meeting, false, true, true, false)
	return c, err
}

func (c *client) join(roomName string, publish, subscribe, hidden, listenSlots bool) (*lk.Room, error) {
	cb := lk.NewRoomCallback()
	request := func(pub *lk.RemoteTrackPublication, rp *lk.RemoteParticipant) {
		if pub.Kind() != lk.TrackKindAudio {
			return
		}
		if c.recorder {
			if rp.Identity() == "audio:slots" || strings.HasPrefix(pub.Name(), "slot:") {
				c.p.fail(fmt.Errorf("recorder saw synthetic publication %s/%s", rp.Identity(), pub.Name()))
				return
			}
			if c.originalSource(rp.Identity(), pub.Name()) < 0 {
				c.p.fail(fmt.Errorf("unexpected recorder original %s/%s; use an empty room", rp.Identity(), pub.Name()))
				return
			}
		} else if !listenSlots || rp.Identity() != "audio:slots" || slotIndex(pub.Name()) < 0 {
			return
		}
		if err := pub.SetSubscribed(true); err != nil {
			c.p.fail(fmt.Errorf("subscribe %s/%s: %w", c.identity, pub.Name(), err))
		}
	}
	cb.OnTrackPublished = request
	cb.OnTrackSubscribed = func(track *webrtc.TrackRemote, pub *lk.RemoteTrackPublication, rp *lk.RemoteParticipant) {
		if !c.recorder && (!listenSlots || rp.Identity() != "audio:slots" || slotIndex(pub.Name()) < 0) {
			c.p.fail(fmt.Errorf("%s received direct original %s/%s", c.identity, rp.Identity(), pub.Name()))
			return
		}
		slot := slotIndex(pub.Name())
		if !c.recorder {
			c.mu.Lock()
			changed := c.slotsSeen[slot] && (c.slotSID[slot] != pub.SID() || c.slotSSRC[slot] != uint32(track.SSRC()))
			c.slotsSeen[slot], c.slotSID[slot], c.slotSSRC[slot] = true, pub.SID(), uint32(track.SSRC())
			c.mu.Unlock()
			if changed {
				c.p.fail(fmt.Errorf("%s slot %d changed SID or SSRC", c.identity, slot))
				return
			}
		}
		owner, name := rp.Identity(), pub.Name()
		go c.readTrack(track, slot, owner, name)
	}
	cb.OnDataPacket = func(data lk.DataPacket, params lk.DataReceiveParams) {
		if !listenSlots {
			return
		}
		msg, ok := data.(*lk.UserDataPacket)
		if !ok || msg.Topic != "audio.slots" {
			return
		}
		if params.SenderIdentity != "audio:slots" {
			c.p.fail(fmt.Errorf("untrusted audio.slots sender %q", params.SenderIdentity))
			return
		}
		var m struct {
			Sources []string `json:"sources"`
		}
		if json.Unmarshal(msg.Payload, &m) != nil || len(m.Sources) != 5 {
			c.p.fail(fmt.Errorf("invalid audio.slots for %s", c.identity))
			return
		}
		var sources [5]string
		for i, source := range m.Sources {
			if source == "" {
				continue
			}
			if source == c.identity || c.sourceIndex(source) < 0 {
				c.p.fail(fmt.Errorf("invalid/self map source %q for %s", source, c.identity))
				return
			}
			for _, previous := range sources[:i] {
				if previous == source {
					c.p.fail(fmt.Errorf("duplicate map source %s for %s", source, c.identity))
					return
				}
			}
			sources[i] = source
		}
		c.mu.Lock()
		c.stats.Maps++
		if sources != c.mapSources {
			c.stats.MapChanges++
			c.mapSources = sources
		}
		c.mu.Unlock()
	}
	cb.OnDisconnected = func() {
		if !c.closed.Load() {
			c.p.fail(fmt.Errorf("%s disconnected", c.identity))
		}
	}
	cb.OnTrackSubscriptionFailed = func(sid string, rp *lk.RemoteParticipant) {
		c.p.fail(fmt.Errorf("%s subscription failed for %s/%s", c.identity, rp.Identity(), sid))
	}
	room := lk.NewRoom(cb)
	token, err := c.p.token(c.identity, roomName, publish, subscribe, hidden, time.Now().UTC().Truncate(time.Second), time.Hour)
	if err != nil {
		return nil, err
	}
	if err = room.JoinWithToken(c.endpoint, token, lk.WithAutoSubscribe(false), lk.WithDisableRegionDiscovery()); err != nil {
		room.Disconnect()
		return nil, err
	}
	// JoinResponse publications do not emit OnTrackPublished.
	for _, rp := range room.GetRemoteParticipants() {
		for _, pub := range rp.TrackPublications() {
			if remote, ok := pub.(*lk.RemoteTrackPublication); ok {
				request(remote, rp)
			}
		}
	}
	return room, nil
}

func slotIndex(name string) int {
	if len(name) != 6 || !strings.HasPrefix(name, "slot:") || name[5] < '0' || name[5] > '4' {
		return -1
	}
	return int(name[5] - '0')
}
func (c *client) sourceIndex(identity string) int {
	s, ok := strings.CutPrefix(identity, "probe_")
	if !ok {
		return -1
	}
	i, err := strconv.Atoi(s)
	if err != nil || i < 0 || i >= c.p.o.n || userID(i) != identity {
		return -1
	}
	return i
}
func (c *client) originalSource(owner, name string) int {
	if owner == "bridge:"+c.p.o.edgeNode {
		i := c.sourceIndex(name)
		if i >= 0 && i%2 == 1 {
			return i
		}
		return -1 // A local original reflected back through Bridge is a loop.
	}
	i := c.sourceIndex(owner)
	if i >= 0 && i%2 == 0 && name == owner {
		return i
	}
	return -1
}
func (c *client) close() {
	c.closed.Store(true)
	if c.main != nil {
		c.main.Disconnect()
	}
}
func (c *client) sourceTotals() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]uint64(nil), c.totals...)
}

func (p *probe) renew() {
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-tick.C:
			if err := p.renewAll(); err != nil {
				p.fail(err)
				return
			}
		}
	}
}
func (p *probe) renewAll() error {
	issued := time.Now().UTC().Truncate(time.Second)
	for _, c := range p.clients {
		command := map[string]any{"version": 1, "node_id": c.node, "meeting_id": p.o.meeting, "user_id": c.identity, "participant_sid": c.main.LocalParticipant.SID(), "issued_at": issued.Format(time.RFC3339), "expires_at": issued.Add(15 * time.Second).Format(time.RFC3339)}
		data, err := json.Marshal(command)
		if err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(p.ctx, 2*time.Second)
		response, err := p.nc.RequestWithContext(ctx, "audio."+c.node+".grant", data)
		cancel()
		if err == nil && string(response.Data) != "ok" {
			err = fmt.Errorf("grant rejected for %s: %q", c.identity, string(response.Data))
		}
		if err != nil {
			return fmt.Errorf("audio lease %s on %s: %w", c.identity, c.node, err)
		}
	}
	return p.nc.FlushTimeout(2 * time.Second)
}
