package rtc

import (
	"errors"
	"slices"
	"time"

	"github.com/pion/webrtc/v4"
	"google.golang.org/protobuf/proto"

	client "github.com/livekit/livekit-server/pkg/roomcontrol/client"
	pb "github.com/livekit/livekit-server/pkg/roomcontrol/control"
	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
)

const (
	BATCH_SIZE    = 16
	CONTROL_QUEUE = 256
)

var errControl = errors.New("invalid room control message or route")

type controlEventKind uint8

const (
	controlActive controlEventKind = iota
	controlResume
	controlLeave
	controlRequest
	controlBridgeOpen
	controlBridgeMsg
	controlBridgeDrop
	controlClose
)

type controlEvent struct {
	kind   controlEventKind
	local  *ParticipantImpl
	bridge *Bridge
	data   []byte
}

// Control хранит состав встречи на этом SFU. Все изменения состояния идут
// через единую шину events в одной горутине loop без мьютексов.
type Control struct {
	logger logger.Logger
	events chan controlEvent
	done   chan struct{}

	// Доступ к картам — только из горутины loop.
	participants map[string]*Participant
	bridges      map[string]*Bridge
}

func newControl(log logger.Logger) *Control {
	c := &Control{
		logger:       log,
		events:       make(chan controlEvent, CONTROL_QUEUE),
		done:         make(chan struct{}),
		participants: make(map[string]*Participant),
		bridges:      make(map[string]*Bridge),
	}
	go c.loop()
	return c
}

// ValidateControlJoin допускает только подключения VC с валидными подписанными claims своей роли.
func ValidateControlJoin(roomName livekit.RoomName, pi routing.ParticipantInit, current types.LocalParticipant) error {
	g := pi.Grants
	id := string(pi.Identity)
	if g == nil || g.Video == nil || id == controlIdentity || g.Identity != id || g.Video.Room != string(roomName) {
		return ErrPermissionDenied
	}

	a := g.Attributes
	session, link := a["vks_session_id"], a["vks_link_id"]
	if isBridgeIdentity(id) {
		if link == "" || session != "" {
			return ErrPermissionDenied
		}
	} else if session == "" || link != "" {
		return ErrPermissionDenied
	}

	if current != nil {
		if !pi.Reconnect || pi.ID != current.ID() {
			return ErrAlreadyJoined
		}
		old := current.ClaimGrants()
		if old == nil {
			return ErrPermissionDenied
		}
		for _, k := range []string{"vks_session_id", "vks_link_id", "vks_is_host"} {
			if old.Attributes[k] != a[k] {
				return ErrPermissionDenied
			}
		}
	}

	return nil
}

func roomControlOf(l types.LocalParticipantListener) *Control {
	if ll, ok := l.(*localParticipantListener); ok && ll != nil && ll.room != nil {
		return ll.room.control
	}
	return nil
}

func (c *Control) emit(ev controlEvent) bool {
	select {
	case c.events <- ev:
		return true
	case <-c.done:
		return false
	}
}

func (c *Control) Active(local types.LocalParticipant) {
	if p, ok := local.(*ParticipantImpl); ok {
		c.emit(controlEvent{kind: controlActive, local: p})
	}
}

func (c *Control) Resume(local types.LocalParticipant) {
	if p, ok := local.(*ParticipantImpl); ok {
		c.emit(controlEvent{kind: controlResume, local: p})
	}
}

func (c *Control) Leave(local types.LocalParticipant) {
	if p, ok := local.(*ParticipantImpl); ok {
		c.emit(controlEvent{kind: controlLeave, local: p})
	}
}

func (c *Control) Close() {
	c.emit(controlEvent{kind: controlClose})
	<-c.done
}

// ServeBridge регистрирует канал моста. Чтение и запись идут независимо от цикла комнаты.
func (c *Control) ServeBridge(local *ParticipantImpl, dc *webrtc.DataChannel) {
	if dc.Negotiated() || !dc.Ordered() || dc.MaxRetransmits() != nil || dc.MaxPacketLifeTime() != nil {
		return
	}

	linkID := local.ClaimGrants().Attributes["vks_link_id"]
	if linkID == "" {
		return
	}

	raw, err := dc.DetachWithDeadline()
	if err != nil {
		return
	}
	defer raw.Close()

	b := &Bridge{
		ID:    linkID,
		Owner: local,
		Out:   make(chan *pb.Message, CONTROL_QUEUE),
		stop:  make(chan struct{}),
	}

	written := make(chan struct{})
	go func() {
		defer close(written)
		// При остановке записи прерываем чтение, даже если сосед молчит.
		defer func() { _ = raw.SetReadDeadline(time.Now()) }()

		var buf []byte
		for {
			select {
			case <-b.stop:
				return
			case <-c.done:
				return
			case msg := <-b.Out:
				data, err := proto.MarshalOptions{}.MarshalAppend(buf[:0], msg)
				if err != nil || len(data) > controlFrameSize {
					return
				}
				if raw.SetWriteDeadline(time.Now().Add(2*time.Second)) != nil {
					return
				}
				if n, err := raw.Write(data); err != nil || n != len(data) {
					return
				}
				buf = data
			}
		}
	}()

	if !c.emit(controlEvent{kind: controlBridgeOpen, bridge: b}) {
		<-written
		return
	}

	buf := make([]byte, controlFrameSize+1)
	for {
		n, text, err := raw.ReadDataChannel(buf)
		if err != nil {
			break
		}
		if text || n > controlFrameSize {
			c.logger.Warnw("invalid room control frame", errControl, "linkID", b.ID)
			break
		}
		if !c.emit(controlEvent{kind: controlBridgeMsg, bridge: b, data: slices.Clone(buf[:n])}) {
			break
		}
	}

	c.emit(controlEvent{kind: controlBridgeDrop, bridge: b})
	<-written
}

func (c *Control) loop() {
	defer close(c.done)

	for ev := range c.events {
		switch ev.kind {
		case controlClose:
			return

		case controlActive:
			local := ev.local
			if local.IsClosed() {
				continue
			}

			g := local.ClaimGrants()
			a := g.Attributes
			if a["vks_session_id"] == "" {
				continue
			}

			id := string(local.Identity())
			if cur := c.participants[id]; cur != nil {
				if cur.Local != local {
					go local.Close(true, types.ParticipantCloseReasonPublicationError, false)
				}
				continue
			}

			info := &pb.Participant{
				Ref:         &pb.ParticipantRef{UserId: id, SessionId: a["vks_session_id"], ParticipantSid: string(local.ID())},
				DisplayName: g.Name,
				IsHost:      a["vks_is_host"] == "true",
				Permissions: &pb.Permissions{},
			}
			for i, name := range []string{"microphone", "camera", "screen"} {
				allowed := a["vks_denied_"+name] != "true" && (info.IsHost || a["vks_default_"+name] == "true")
				setSource(info.Permissions, pb.Source(i+1), allowed)
			}

			p := &Participant{Info: info, Local: local}
			// Права применяем сразу при ACTIVE, независимо от готовности reliable DataChannel.
			p.applyRights(info.Permissions)
			if local.IsClosed() {
				continue
			}

			// Рассылаем Joined до вставки в карту: сам участник получит только Snapshot.
			c.broadcast(nil, &pb.Message{Payload: &pb.Message_ParticipantsJoined{
				ParticipantsJoined: &pb.ParticipantsJoined{Participants: []*pb.Participant{info}},
			}})
			c.participants[id] = p

			if p.canWriteReliable() {
				p.sendRoster(c.roster(), true)
			}

		case controlResume:
			p := c.participants[string(ev.local.Identity())]
			if p == nil || p.Local != ev.local || ev.local.IsClosed() || !p.canWriteReliable() {
				continue
			}
			p.sendRoster(c.roster(), true)

		case controlLeave:
			if id := ev.local.ClaimGrants().Attributes["vks_link_id"]; id != "" {
				if b := c.bridges[id]; b != nil && b.Owner == ev.local {
					c.drop(b)
				}
				continue
			}

			id := string(ev.local.Identity())
			if p := c.participants[id]; p != nil && p.Local == ev.local {
				delete(c.participants, id)
				c.broadcast(nil, &pb.Message{Payload: &pb.Message_ParticipantsLeft{
					ParticipantsLeft: &pb.ParticipantsLeft{Participants: []*pb.ParticipantRef{p.Info.Ref}},
				}})
			}

		case controlRequest:
			p := c.participants[string(ev.local.Identity())]
			if p == nil || p.Local != ev.local || ev.local.IsClosed() {
				continue
			}

			var req client.Request
			if len(ev.data) > 4096 || proto.Unmarshal(ev.data, &req) != nil {
				req.Payload = nil
			}

			ref := p.Info.Ref
			msg := new(pb.Message)
			switch v := req.Payload.(type) {
			case *client.Request_SetHand:
				if v.SetHand.Raised != nil {
					msg.Payload = &pb.Message_HandChanged{HandChanged: &pb.HandChanged{Participant: ref, Raised: *v.SetHand.Raised}}
				}

			case *client.Request_SetPermission:
				sp := v.SetPermission
				if sp.UserId == "" || sp.ParticipantSid == "" {
					break
				}
				if !p.Info.IsHost {
					c.reply(p, pb.ErrorCode_ERROR_CODE_FORBIDDEN)
					continue
				}
				target := c.participants[sp.UserId]
				if target == nil || target.Info.Ref.ParticipantSid != sp.ParticipantSid {
					c.reply(p, pb.ErrorCode_ERROR_CODE_STALE_SESSION)
					continue
				}
				msg.Payload = &pb.Message_SetPermission{SetPermission: &pb.SetPermission{
					Actor:   ref,
					Target:  target.Info.Ref,
					Source:  pb.Source(sp.Source),
					Allowed: sp.Allowed,
				}}
			}

			if c.handle(nil, msg) != nil {
				c.reply(p, pb.ErrorCode_ERROR_CODE_INVALID_REQUEST)
			}

		case controlBridgeOpen:
			b := ev.bridge
			if c.bridges[b.ID] != nil || b.Owner.IsClosed() {
				close(b.stop)
				continue
			}

			ok := true
			for batch := range slices.Chunk(c.roster(), BATCH_SIZE) {
				if !b.send(&pb.Message{Payload: &pb.Message_ParticipantsJoined{
					ParticipantsJoined: &pb.ParticipantsJoined{Participants: batch},
				}}) {
					ok = false
					break
				}
			}
			if !ok {
				close(b.stop)
				continue
			}
			c.bridges[b.ID] = b

		case controlBridgeMsg:
			if c.bridges[ev.bridge.ID] != ev.bridge {
				continue
			}
			msg := new(pb.Message)
			if proto.Unmarshal(ev.data, msg) != nil {
				c.logger.Warnw("invalid room control frame", errControl, "linkID", ev.bridge.ID)
				c.drop(ev.bridge)
				continue
			}
			if err := c.handle(ev.bridge, msg); err != nil {
				c.logger.Warnw("invalid room control message", err, "linkID", ev.bridge.ID)
				c.drop(ev.bridge)
			}

		case controlBridgeDrop:
			c.drop(ev.bridge)
		}
	}
}

func (c *Control) roster() []*pb.Participant {
	rows := make([]*pb.Participant, 0, len(c.participants))
	for _, p := range c.participants {
		rows = append(rows, p.Info)
	}
	return rows
}

func (c *Control) find(ref *pb.ParticipantRef) *Participant {
	p := c.participants[ref.GetUserId()]
	if p == nil || !proto.Equal(p.Info.Ref, ref) {
		return nil
	}
	return p
}

func (c *Control) drop(b *Bridge) {
	if c.bridges[b.ID] != b {
		return
	}

	delete(c.bridges, b.ID)
	close(b.stop)
	// Отклонённый второй канал не должен закрыть действующее подключение.
	if !b.Owner.IsClosed() {
		go b.Owner.Close(true, types.ParticipantCloseReasonDataChannelError, false)
	}

	var refs []*pb.ParticipantRef
	for id, p := range c.participants {
		if p.Via == b {
			refs = append(refs, p.Info.Ref)
			delete(c.participants, id)
		}
	}

	for batch := range slices.Chunk(refs, BATCH_SIZE) {
		c.broadcast(b, &pb.Message{Payload: &pb.Message_ParticipantsLeft{
			ParticipantsLeft: &pb.ParticipantsLeft{Participants: batch},
		}})
	}
}

func (c *Control) broadcast(from *Bridge, msg *pb.Message) {
	for _, p := range c.participants {
		if p.Local != nil {
			p.notify(msg)
		}
	}

	var slow []*Bridge
	for _, b := range c.bridges {
		if b != from && !b.send(msg) {
			slow = append(slow, b)
		}
	}
	for _, b := range slow {
		c.drop(b)
	}
}

func (c *Control) reply(p *Participant, code pb.ErrorCode) {
	if p == nil {
		return
	}
	if p.Local != nil {
		p.send(&client.Event{Payload: &client.Event_Error{Error: &client.Error{Code: client.ErrorCode(code)}}})
		return
	}
	msg := &pb.Message{Payload: &pb.Message_Error{Error: &pb.Error{Actor: p.Info.Ref, Code: code}}}
	if !p.Via.send(msg) {
		c.drop(p.Via)
	}
}

// handle выполняется в горутине loop. Для локальных команд from равен nil.
func (c *Control) handle(from *Bridge, msg *pb.Message) error {
	switch v := msg.Payload.(type) {
	case *pb.Message_ParticipantsJoined:
		rows := v.ParticipantsJoined.Participants
		if len(rows) == 0 {
			return errControl
		}

		added := rows[:0]
		for _, info := range rows {
			if info.Ref == nil || info.Permissions == nil {
				return errControl
			}
			if c.participants[info.Ref.UserId] == nil {
				added = append(added, info)
			}
		}

		for _, info := range added {
			c.participants[info.Ref.UserId] = &Participant{Info: info, Via: from}
		}
		for batch := range slices.Chunk(added, BATCH_SIZE) {
			c.broadcast(from, &pb.Message{Payload: &pb.Message_ParticipantsJoined{
				ParticipantsJoined: &pb.ParticipantsJoined{Participants: batch},
			}})
		}

	case *pb.Message_ParticipantsLeft:
		refs := v.ParticipantsLeft.Participants
		if len(refs) == 0 {
			return errControl
		}

		removed := refs[:0]
		for _, ref := range refs {
			if p := c.find(ref); p != nil && p.Via == from {
				delete(c.participants, ref.UserId)
				removed = append(removed, ref)
			}
		}
		for batch := range slices.Chunk(removed, BATCH_SIZE) {
			c.broadcast(from, &pb.Message{Payload: &pb.Message_ParticipantsLeft{
				ParticipantsLeft: &pb.ParticipantsLeft{Participants: batch},
			}})
		}

	case *pb.Message_Error:
		e := v.Error
		if actor := c.find(e.Actor); actor != nil && actor.Via != from {
			c.reply(actor, e.Code)
		}

	case *pb.Message_SetPermission:
		sp := v.SetPermission
		if sp.Allowed == nil || sp.Source < pb.Source_SOURCE_MICROPHONE || sp.Source > pb.Source_SOURCE_SCREEN {
			return errControl
		}

		actor, target := c.find(sp.Actor), c.find(sp.Target)
		switch {
		case actor == nil:
			return nil
		case target == nil:
			c.reply(actor, pb.ErrorCode_ERROR_CODE_STALE_SESSION)
		case actor.Via != from || !actor.Info.IsHost || actor == target:
			c.reply(actor, pb.ErrorCode_ERROR_CODE_FORBIDDEN)
		case target.Local != nil:
			next := proto.CloneOf(target.Info.Permissions)
			setSource(next, sp.Source, *sp.Allowed)
			if proto.Equal(target.Info.Permissions, next) {
				return nil
			}
			// Сообщаем об изменении прав только после их фактического применения.
			target.applyRights(next)
			if target.Local.IsClosed() {
				c.reply(actor, pb.ErrorCode_ERROR_CODE_UNAVAILABLE)
				return nil
			}
			target.Info = proto.CloneOf(target.Info)
			target.Info.Permissions = next
			c.broadcast(nil, &pb.Message{Payload: &pb.Message_PermissionsChanged{
				PermissionsChanged: &pb.PermissionsChanged{Target: target.Info.Ref, Permissions: next},
			}})
		case target.Via == from:
			c.reply(actor, pb.ErrorCode_ERROR_CODE_UNAVAILABLE)
		case !target.Via.send(msg):
			c.drop(target.Via)
			c.reply(actor, pb.ErrorCode_ERROR_CODE_UNAVAILABLE)
		}

	case *pb.Message_HandChanged:
		e := v.HandChanged
		p := c.find(e.Participant)
		if p == nil || p.Via != from {
			return errControl
		}
		if p.Info.HandRaised == e.Raised {
			return nil
		}
		p.Info = proto.CloneOf(p.Info)
		p.Info.HandRaised = e.Raised
		c.broadcast(from, msg)

	case *pb.Message_PermissionsChanged:
		e := v.PermissionsChanged
		p := c.find(e.Target)
		if p == nil || p.Via != from || e.Permissions == nil {
			return errControl
		}
		if proto.Equal(p.Info.Permissions, e.Permissions) {
			return nil
		}
		p.Info = proto.CloneOf(p.Info)
		p.Info.Permissions = e.Permissions
		c.broadcast(from, msg)

	default:
		return errControl
	}
	return nil
}
