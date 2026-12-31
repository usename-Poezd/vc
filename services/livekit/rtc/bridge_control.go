package rtc

import (
	"errors"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/pion/webrtc/v4"

	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/sfu/datachannel"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
)

const bridgeControlLabel = "vks.roomcontrol.v2"

func canonicalControlUUID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id.String() == value
}

// Coordinates come only from the immutable, signed Bridge claims.
func (r *Room) bridgeCoordinates(p *ParticipantImpl) (origin, edge, command string, valid bool) {
	if r.control == nil || !isBridgeIdentity(string(p.Identity())) || p.IsRecorder() || p.IsAgent() {
		return
	}
	return ControlBridgeClaims(string(p.Identity()), string(r.Name()), r.control.Node(), p.ClaimGrants())
}

// ControlBridgeClaims validates a replacement before upstream duplicate-identity
// handling can disconnect an existing trusted Bridge.
func ControlBridgeClaims(identity, meeting, node string, grants *auth.ClaimGrants) (origin, edge, command string, valid bool) {
	if grants == nil || grants.Video == nil || !isBridgeIdentity(identity) || grants.GetParticipantKind() != livekit.ParticipantInfo_STANDARD {
		return
	}
	video := grants.Video
	if !video.RoomJoin || video.Room != meeting || !video.GetCanPublish() || !video.GetCanSubscribe() ||
		video.GetCanPublishData() || video.GetCanUpdateOwnMetadata() || video.Hidden || video.Recorder ||
		len(video.CanPublishSources) != 0 {
		return
	}
	if _, present := grants.Attributes["vks_session_id"]; present {
		return
	}
	if _, present := grants.Attributes["vks_bridge_session"]; present {
		return
	}
	origin = grants.Attributes["vks_root_id"]
	edge = strings.TrimPrefix(identity, "bridge:")
	command = grants.Attributes["vks_bridge_command"]
	valid = validID(origin) && validID(edge) && canonicalControlUUID(command) && (node == origin) != (node == edge) &&
		ControlIncarnation(origin, grants.Attributes["vks_root_started_at"]) == nil
	return
}

func (r *Room) bindBridgeControl(p *ParticipantImpl) bool {
	_, edge, _, valid := r.bridgeCoordinates(p)
	if !valid || r.IsClosed() {
		return false
	}
	p.controlMu.Lock()
	if p.controlRoom != nil {
		p.controlMu.Unlock()
		return false
	}
	p.controlRoom = r
	p.controlMu.Unlock()
	p.AddOnClose("vks:bridge-control", func(types.LocalParticipant) { p.closeBridgeControl() })
	r.controlBridgeMu.Lock()
	if r.IsClosed() || p.IsClosed() {
		r.controlBridgeMu.Unlock()
		return false
	}
	if r.controlBridges == nil {
		r.controlBridges = make(map[string]*ParticipantImpl)
	}
	previous := r.controlBridges[edge]
	r.controlBridges[edge] = p
	r.controlBridgeMu.Unlock()
	if previous != nil && previous != p {
		previous.closeBridgeControl()
		_ = previous.Close(true, types.ParticipantCloseReasonDuplicateIdentity, false)
	}
	return !p.IsClosed()
}

func (p *ParticipantImpl) closeBridgeControl() {
	p.controlMu.Lock()
	r := p.controlRoom
	p.controlMu.Unlock()
	if r == nil {
		return
	}
	edge := strings.TrimPrefix(string(p.Identity()), "bridge:")
	r.controlBridgeMu.Lock()
	if r.controlBridges[edge] == p {
		delete(r.controlBridges, edge)
	}
	link, stop := p.bridgeLink, p.bridgeStop
	p.bridgeLink, p.bridgeStop = nil, nil
	r.controlBridgeMu.Unlock()
	if link != nil {
		link.Close()
	}
	if stop != nil {
		stop()
	}
}

// Called inside publisher OnOpen, before the ordinary detached-channel path.
func (p *ParticipantImpl) openBridgeControl(dc *webrtc.DataChannel, release func()) {
	reject := func() {
		_ = dc.Close()
		release()
	}
	p.controlMu.Lock()
	r := p.controlRoom
	p.controlMu.Unlock()
	if r == nil {
		reject()
		return
	}
	if !dc.Ordered() || dc.MaxRetransmits() != nil || dc.MaxPacketLifeTime() != nil {
		reject()
		p.failBridgeControl()
		return
	}
	r.controlBridgeMu.Lock()
	origin, edge, command, valid := r.bridgeCoordinates(p)
	if !valid || r.IsClosed() || p.IsClosed() || r.controlBridges[edge] != p || p.bridgeClaimed {
		r.controlBridgeMu.Unlock()
		reject()
		p.failBridgeControl()
		return
	}
	p.bridgeClaimed = true
	r.controlBridgeMu.Unlock()

	raw, err := dc.DetachWithDeadline()
	if err != nil {
		reject()
		p.failBridgeControl()
		return
	}
	var stopOnce sync.Once
	stop := func() {
		stopOnce.Do(func() {
			_ = raw.Close()
			_ = dc.Close()
			release()
			go p.failBridgeControl()
		})
	}
	dc.OnClose(stop)
	dc.OnError(func(error) { stop() })
	r.controlBridgeMu.Lock()
	if r.controlBridges[edge] != p || p.IsClosed() || r.IsClosed() {
		r.controlBridgeMu.Unlock()
		stop()
		return
	}
	p.bridgeStop = stop
	r.controlBridgeMu.Unlock()

	go func() {
		defer stop()
		if err := raw.SetReadDeadline(time.Now().Add(20 * time.Second)); err != nil {
			return
		}
		buffer := make([]byte, 16384)
		n, text, err := raw.ReadDataChannel(buffer)
		if err != nil || text || n != 36 || !canonicalControlUUID(string(buffer[:n])) {
			return
		}
		instance := string(buffer[:n])
		if err := raw.SetReadDeadline(time.Time{}); err != nil {
			return
		}
		writer := datachannel.NewDataChannelWriterReliable(dc, raw, 0)
		write := func(frame []byte) error {
			if len(frame) == 0 || len(frame) > 16384 {
				return errors.New("invalid room control frame size")
			}
			n, err := writer.WriteWithBufferLimit(frame, 1<<20)
			if err == nil && n != len(frame) {
				err = io.ErrShortWrite
			}
			return err
		}
		// Validate and attach under the same registration lock: a stale OnOpen
		// can never replace the Link of a newer participant with this identity.
		r.controlBridgeMu.Lock()
		currentOrigin, currentEdge, currentCommand, valid := r.bridgeCoordinates(p)
		if !valid || currentOrigin != origin || currentEdge != edge || currentCommand != command ||
			r.IsClosed() || p.IsClosed() || r.controlBridges[edge] != p {
			r.controlBridgeMu.Unlock()
			return
		}
		link, err := r.control.AttachLink(origin, edge, command, instance, write, stop)
		if err == nil {
			p.bridgeLink = link
		}
		r.controlBridgeMu.Unlock()
		if err != nil {
			return
		}
		defer link.Close()
		for {
			n, text, err := raw.ReadDataChannel(buffer)
			if err != nil || text || n == 0 || n > 16384 {
				return
			}
			// Receive decodes synchronously before this buffer can be reused.
			if err := link.Receive(buffer[:n]); err != nil {
				return
			}
		}
	}()
}

func (p *ParticipantImpl) failBridgeControl() {
	p.closeBridgeControl()
	_ = p.Close(true, types.ParticipantCloseReasonServiceRequestRemoveParticipant, false)
}
