package rtc

import (
	"errors"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	client "github.com/livekit/livekit-server/pkg/roomcontrol/client"
	pb "github.com/livekit/livekit-server/pkg/roomcontrol/control"
	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/livekit-server/pkg/rtc/types"
)

const (
	maxPeople    = 512
	controlQueue = 128
)

var errControl = errors.New("invalid room control message or route")

// RoomControl хранит состав встречи на этом SFU. Под mu меняем состав
// и ставим события в очередь. Сетевые операции и SetPermission выполняем вне блокировки.
type RoomControl struct {
	room    *Room
	workers sync.WaitGroup

	mu           sync.Mutex
	participants map[string]*Participant
	bridges      map[string]*Bridge
	saved        map[string]savedState
}

func newRoomControl(room *Room) *RoomControl {
	return &RoomControl{
		room:         room,
		participants: make(map[string]*Participant),
		bridges:      make(map[string]*Bridge),
		saved:        make(map[string]savedState),
	}
}

// Go API задаёт роль и права в подписанном JWT. Здесь отличаем участников
// встречи от обычных подключений LiveKit и не даём заменить текущую сессию.
func (r *Room) ControlFor(pi routing.ParticipantInit, current types.LocalParticipant) (*RoomControl, error) {
	g := pi.Grants
	id := string(pi.Identity)
	if g == nil || g.Video == nil || id == controlIdentity {
		return nil, ErrPermissionDenied
	}

	a := g.Attributes
	old, _ := current.(*ParticipantImpl)
	session, link := a["vks_session_id"], a["vks_link_id"]
	if isBridgeIdentity(id) {
		if link == "" || session != "" {
			return nil, ErrPermissionDenied
		}
	} else if link != "" {
		return nil, ErrPermissionDenied
	} else if session == "" && (old == nil || old.params.Control == nil) {
		return nil, nil
	}

	if g.Identity != id || g.Video.Room != string(r.Name()) {
		return nil, ErrPermissionDenied
	}

	if current != nil {
		if old == nil || old.params.Control != r.control || !pi.Reconnect || pi.ID != old.ID() {
			return nil, ErrAlreadyJoined
		}

		for _, k := range []string{"vks_session_id", "vks_link_id", "vks_is_host"} {
			if old.params.Grants.Attributes[k] != a[k] {
				return nil, ErrPermissionDenied
			}
		}
	}

	return r.control, nil
}

// find сверяет всю тройку идентификаторов, чтобы не принять команду для старой сессии.
func (r *RoomControl) find(ref *pb.ParticipantRef) *Participant {
	p := r.participants[ref.GetUserId()]
	if p == nil || !proto.Equal(p.Info.Ref, ref) {
		return nil
	}

	return p
}

// roster собирает текущий состав для нового Bridge или снимка клиента.
func (r *RoomControl) roster() []*pb.Participant {
	rows := make([]*pb.Participant, 0, len(r.participants))

	for _, p := range r.participants {
		rows = append(rows, p.Info)
	}

	return rows
}

// active запускает обработку прав и отправку событий один раз на подключение.
func (r *RoomControl) active(p *Participant) {
	r.room.lock.RLock()
	defer r.room.lock.RUnlock()

	r.mu.Lock()
	defer r.mu.Unlock()

	local := p.Local
	if p.out != nil || local.IsClosed() || r.room.IsClosed() || r.room.participants[local.Identity()] != local {
		return
	}

	p.out = make(chan *client.Event, controlQueue)
	p.commands = make(chan *pb.SetPermission, controlQueue)

	// Права и события идут по разным очередям: запись в сеть не задерживает отзыв прав.
	r.workers.Go(func() { r.permissions(p) })
	r.workers.Go(p.sendEvents)
}

// При восстановлении транспорта сохраняем участника и повторяем только снимок.
func (r *RoomControl) resume(p *Participant) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.participants[string(p.Local.Identity())] == p {
		p.sendRoster(r.roster(), true)
	}
}

// permissions сначала применяет начальные права, затем выполняет команды
// в порядке поступления на этот SFU. У каждой локальной сессии своя очередь.
func (r *RoomControl) permissions(p *Participant) {
	local := p.Local
	id := string(local.Identity())
	a := local.params.Grants.Attributes
	ref := &pb.ParticipantRef{UserId: id, SessionId: a["vks_session_id"], ParticipantSid: string(local.ID())}

	r.mu.Lock()
	s := r.saved[id]
	r.mu.Unlock()

	info := &pb.Participant{
		Ref:         ref,
		DisplayName: local.params.Grants.Name,
		IsHost:      a["vks_is_host"] == "true",
		Permissions: &pb.Permissions{},
	}

	// Руку и права восстанавливаем только для той же сессии. Запреты действуют дольше.
	restore := s.info != nil && s.info.Ref.SessionId == ref.SessionId && time.Now().Before(s.until)
	if restore {
		info.Permissions, info.HandRaised = proto.CloneOf(s.info.Permissions), s.info.HandRaised
	}

	for i, name := range []string{"microphone", "camera", "screen"} {
		source := pb.Source(i + 1)
		if a["vks_denied_"+name] == "true" {
			s.denied |= 1 << source
		}

		if s.denied&(1<<source) != 0 {
			setSource(info.Permissions, source, false)
		} else if !restore {
			setSource(info.Permissions, source, info.IsHost || a["vks_default_"+name] == "true")
		}
	}

	ok := p.applyRights(info.Permissions)

	r.mu.Lock()
	if !ok || local.IsClosed() || r.room.IsClosed() || r.participants[id] != nil || len(r.participants) >= maxPeople {
		r.mu.Unlock()
		_ = local.Close(true, types.ParticipantCloseReasonPublicationError, false)
		return
	}

	// Рассылаем Joined до добавления в карту: сам участник получит только снимок.
	r.broadcast(nil, joined([]*pb.Participant{info}))

	p.Info = info
	r.participants[id] = p
	r.saved[id] = savedState{denied: s.denied}
	p.sendRoster(r.roster(), true)
	r.mu.Unlock()

	for {
		select {
		case <-local.CloseDone():
			return

		case cmd := <-p.commands:
			r.mu.Lock()
			if local.IsClosed() || r.room.IsClosed() || r.participants[id] != p {
				r.mu.Unlock()
				return
			}

			if r.find(cmd.Actor) == nil {
				r.mu.Unlock()
				continue
			}

			next := proto.CloneOf(p.Info.Permissions)
			setSource(next, cmd.Source, *cmd.Allowed)
			r.mu.Unlock()

			// Пока LiveKit меняет права, участник может отключиться. Снова проверяем владельца.
			ok := p.applyRights(next)

			r.mu.Lock()
			if !ok || local.IsClosed() || r.room.IsClosed() || r.participants[id] != p {
				r.reply(r.find(cmd.Actor), pb.ErrorCode_ERROR_CODE_UNAVAILABLE)
				r.mu.Unlock()
				_ = local.Close(true, types.ParticipantCloseReasonPublicationError, false)
				return
			}

			// Явный запрет сохраняем даже при уже выключенном источнике.
			if *cmd.Allowed {
				s.denied &^= 1 << cmd.Source
			} else {
				s.denied |= 1 << cmd.Source
			}

			r.saved[id] = savedState{denied: s.denied}
			e := &pb.PermissionsChanged{Target: ref, Permissions: next}
			r.handle(nil, &pb.Message{Payload: &pb.Message_PermissionsChanged{PermissionsChanged: e}})
			r.mu.Unlock()
		}
	}
}

// leave удаляет только то подключение, для которого сработал обработчик закрытия.
func (r *RoomControl) leave(p *ParticipantImpl) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if p.bridge != nil {
		r.drop(p.bridge)
		return
	}

	id := string(p.Identity())
	if m := r.participants[id]; m == p.control {
		s := r.saved[id]
		s.info, s.until = m.Info, time.Now().Add(2*time.Minute)
		r.saved[id] = s

		delete(r.participants, id)
		r.broadcast(nil, left([]*pb.ParticipantRef{m.Info.Ref}))
	}
}

// Комната и транспорт издателя используют один и тот же Bridge.
func (r *RoomControl) registerBridge(b *Bridge) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.bridges[b.ID] != nil {
		return ErrAlreadyJoined
	}

	r.bridges[b.ID] = b
	return nil
}

// drop удаляет всех участников, чей маршрут проходил через отключённый Bridge.
func (r *RoomControl) drop(b *Bridge) {
	if r.bridges[b.ID] != b {
		return
	}

	delete(r.bridges, b.ID)
	close(b.stop)

	var refs []*pb.ParticipantRef
	for id, p := range r.participants {
		if p.Via == b {
			refs = append(refs, p.Info.Ref)
			delete(r.participants, id)
		}
	}

	if len(refs) > 0 {
		r.broadcast(b, left(refs))
	}
}

func joined(rows []*pb.Participant) *pb.Message {
	return &pb.Message{Payload: &pb.Message_ParticipantsJoined{ParticipantsJoined: &pb.ParticipantsJoined{Participants: rows}}}
}

func left(refs []*pb.ParticipantRef) *pb.Message {
	return &pb.Message{Payload: &pb.Message_ParticipantsLeft{ParticipantsLeft: &pb.ParticipantsLeft{Participants: refs}}}
}

// broadcast пропускает входящий Bridge. Для локального события from равен nil.
func (r *RoomControl) broadcast(from *Bridge, msg *pb.Message) {
	if r.room.IsClosed() {
		return
	}

	for _, p := range r.participants {
		if p.Local != nil {
			p.notify(msg)
		}
	}

	var slow []*Bridge
	for _, b := range r.bridges {
		if b != from && b.Out != nil && !b.send(msg) {
			slow = append(slow, b)
		}
	}

	// Ставим Left в очереди остальных соседей только после исходного события.
	for _, b := range slow {
		r.drop(b)
	}
}

// reply возвращает ошибку только в сессию автора команды.
func (r *RoomControl) reply(p *Participant, code pb.ErrorCode) {
	if p == nil {
		return
	}

	if p.Local != nil {
		p.send(&client.Event{Payload: &client.Event_Error{Error: &client.Error{Code: client.ErrorCode(code)}}})
		return
	}

	msg := &pb.Message{Payload: &pb.Message_Error{Error: &pb.Error{Actor: p.Info.Ref, Code: code}}}
	if !p.Via.send(msg) {
		r.drop(p.Via)
	}
}

// handle вызывается под mu. Для локальных команд from равен nil.
func (r *RoomControl) handle(from *Bridge, msg *pb.Message) error {
	switch v := msg.Payload.(type) {
	case *pb.Message_ParticipantsJoined:
		rows := v.ParticipantsJoined.Participants
		if len(rows) == 0 || len(rows) > maxPeople {
			return errControl
		}

		// Go API гарантирует одного владельца. Уже известные записи не рассылаем повторно.
		added := rows[:0]
		for _, info := range rows {
			if info.Ref == nil || info.Permissions == nil {
				return errControl
			}
			if r.participants[info.Ref.UserId] == nil {
				added = append(added, info)
			}
		}

		if len(r.participants)+len(added) > maxPeople {
			return errControl
		}
		for _, info := range added {
			r.participants[info.Ref.UserId] = &Participant{Info: info, Via: from}
		}

		if len(added) > 0 {
			r.broadcast(from, joined(added))
		}

	case *pb.Message_ParticipantsLeft:
		refs := v.ParticipantsLeft.Participants
		if len(refs) == 0 || len(refs) > maxPeople {
			return errControl
		}

		// Запоздалый Left не должен удалить новую сессию.
		removed := refs[:0]
		for _, ref := range refs {
			if p := r.find(ref); p != nil && p.Via == from {
				delete(r.participants, ref.UserId)
				removed = append(removed, ref)
			}
		}

		if len(removed) > 0 {
			r.broadcast(from, left(removed))
		}

	case *pb.Message_Error:
		e := v.Error
		if actor := r.find(e.Actor); actor != nil && actor.Via != from {
			r.reply(actor, e.Code)
		}

	case *pb.Message_SetPermission:
		c := v.SetPermission
		if c.Allowed == nil || c.Source < pb.Source_SOURCE_MICROPHONE || c.Source > pb.Source_SOURCE_SCREEN {
			return errControl
		}

		actor, target := r.find(c.Actor), r.find(c.Target)

		switch {
		case actor == nil:
			return nil // Автор уже вышел.
		case target == nil:
			r.reply(actor, pb.ErrorCode_ERROR_CODE_STALE_SESSION)
		case actor.Via != from || !actor.Info.IsHost || actor == target:
			r.reply(actor, pb.ErrorCode_ERROR_CODE_FORBIDDEN)
		case target.Local != nil:
			select {
			case target.commands <- c:
			default:
				r.reply(actor, pb.ErrorCode_ERROR_CODE_UNAVAILABLE)
			}
		case target.Via == from:
			r.reply(actor, pb.ErrorCode_ERROR_CODE_UNAVAILABLE)
		case !target.Via.send(msg):
			r.drop(target.Via)
			r.reply(actor, pb.ErrorCode_ERROR_CODE_UNAVAILABLE)
		}

	case *pb.Message_HandChanged:
		e := v.HandChanged
		p := r.find(e.Participant)
		if p == nil || p.Via != from {
			return errControl
		}
		if p.Info.HandRaised == e.Raised {
			return nil
		}

		p.Info = proto.CloneOf(p.Info)
		p.Info.HandRaised = e.Raised
		r.broadcast(from, msg)

	case *pb.Message_PermissionsChanged:
		e := v.PermissionsChanged
		p := r.find(e.Target)
		if p == nil || p.Via != from || e.Permissions == nil {
			return errControl
		}
		if proto.Equal(p.Info.Permissions, e.Permissions) {
			return nil
		}

		p.Info = proto.CloneOf(p.Info)
		p.Info.Permissions = e.Permissions
		r.broadcast(from, msg)

	default:
		return errControl
	}
	return nil
}
