package audio

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nuid"
)

func ValidID(s string) bool {
	if len(s) == 0 || len(s) > 128 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}
func participantSID(s string) bool {
	if len(s) <= 3 || len(s) > 128 || !strings.HasPrefix(s, "PA_") {
		return false
	}
	for i := 3; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9') {
			return false
		}
	}
	return true
}

type controlEnvelope struct {
	Version   int             `json:"version"`
	Op        string          `json:"op"`
	Meeting   string          `json:"meeting_id"`
	Admission *Admission      `json:"admission,omitempty"`
	SID       string          `json:"participant_sid,omitempty"`
	User      string          `json:"user_id,omitempty"`
	Epoch     string          `json:"epoch,omitempty"`
	Revision  uint64          `json:"revision,omitempty"`
	Sessions  []SessionState  `json:"sessions,omitempty"`
	Request   *ControlRequest `json:"request,omitempty"`
	Error     string          `json:"error,omitempty"`
	Ended     bool            `json:"ended,omitempty"`
	Instance  string          `json:"instance,omitempty"`
	Sequence  uint64          `json:"sequence,omitempty"`
}
type peerFence struct {
	instance string
	sequence uint64
	retired  map[string]bool
}
type roomBinding struct {
	controlMu  sync.Mutex
	lastPushed uint64
	peers      map[string]*peerFence
	authority  *Authority
	remote     map[string]time.Time
	origin     string
	epoch      string
	ended      bool
}
type LocalSession struct {
	mu          sync.Mutex
	bus         *Bus
	State       SessionState
	epoch       string
	revision    uint64
	apply       func(MediaPermissions) bool
	send        func(ControlSnapshot)
	closed      bool
	ended       bool
	last        ControlSnapshot
	requestBusy bool
}

// Bus retains pointers to live RTC rooms and local transports only; no room
// state survives UnbindRoom. Reconciliation is room/node liveness, not a grant.
type Bus struct {
	nc          *nats.Conn
	node        string
	instance    string
	sequence    uint64
	reconcileMu sync.Mutex
	mu          sync.Mutex
	rooms       map[string]*roomBinding
	sessions    map[string]map[string]*LocalSession
	ensure      func(context.Context, string) (func(), error)
	stop        chan struct{}
	workers     sync.WaitGroup
	closed      bool
}

func Connect(node, endpoint, password, ca string) (*Bus, error) {
	u, err := url.Parse(endpoint)
	if !ValidID(node) || password == "" || err != nil || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Opaque != "" {
		return nil, errors.New("invalid room control NATS settings")
	}
	b := &Bus{node: node, instance: nuid.Next(), rooms: make(map[string]*roomBinding), sessions: make(map[string]map[string]*LocalSession), stop: make(chan struct{})}
	opts := []nats.Option{nats.Name("audio-" + node), nats.UserInfo("audio-"+node, password), nats.NoEcho(), nats.CustomInboxPrefix("_INBOX.permissions." + node), nats.MaxReconnects(-1), nats.ReconnectBufSize(-1), nats.ReconnectWait(time.Second), nats.Timeout(2 * time.Second), nats.PingInterval(2 * time.Second), nats.MaxPingsOutstanding(2), nats.ReconnectHandler(func(*nats.Conn) { go b.reconcile() })}
	if u.Scheme == "tls" && ca != "" {
		opts = append(opts, nats.RootCAs(ca))
	} else if u.Scheme != "nats" || ca != "" {
		return nil, errors.New("inconsistent room control TLS settings")
	}
	b.nc, err = nats.Connect(u.String(), opts...)
	if err != nil {
		return nil, err
	}
	_, err = b.nc.Subscribe("roomctl."+node+".from.*", func(m *nats.Msg) { go b.handle(m) })
	if err == nil {
		_, err = b.nc.Subscribe("roomctl."+node+".lifecycle", func(m *nats.Msg) {
			var q struct {
				Version int    `json:"version"`
				Meeting string `json:"meeting_id"`
				State   string `json:"state"`
			}
			if json.Unmarshal(m.Data, &q) != nil || q.Version != 1 || !ValidID(q.Meeting) || q.State != "ended" {
				return
			}
			b.endRoom(q.Meeting)
			_ = m.Respond([]byte("ok"))
		})
	}
	if err == nil {
		_, err = b.nc.Subscribe("roomctl."+node+".occupancy", b.handleOccupancy)
	}
	if err == nil {
		err = b.nc.FlushTimeout(2 * time.Second)
	}
	if err == nil {
		err = b.nc.LastError()
	}
	if err != nil {
		b.nc.Close()
		return nil, err
	}
	b.workers.Add(1)
	go b.run()
	return b, nil
}
func occupancyMeeting(data []byte) string {
	if len(data) > 512 || !utf8.Valid(data) {
		return ""
	}
	d := json.NewDecoder(bytes.NewReader(data))
	if token, err := d.Token(); err != nil || token != json.Delim('{') {
		return ""
	}
	var meeting string
	var version int
	var seenMeeting, seenVersion bool
	for d.More() {
		key, err := d.Token()
		if err != nil {
			return ""
		}
		switch key {
		case "version":
			if seenVersion || d.Decode(&version) != nil || version != 1 {
				return ""
			}
			seenVersion = true
		case "meeting_id":
			if seenMeeting || d.Decode(&meeting) != nil || !ValidID(meeting) {
				return ""
			}
			seenMeeting = true
		default:
			return ""
		}
	}
	if token, err := d.Token(); err != nil || token != json.Delim('}') || !seenMeeting || !seenVersion {
		return ""
	}
	if _, err := d.Token(); err != io.EOF {
		return ""
	}
	return meeting
}

func (b *Bus) handleOccupancy(m *nats.Msg) {
	if !strings.HasPrefix(m.Reply, "_INBOX.api.") {
		return
	}
	meeting := occupancyMeeting(m.Data)
	if meeting == "" {
		return
	}
	b.mu.Lock()
	closed := b.closed
	b.mu.Unlock()
	if closed {
		return
	}
	reply := "empty"
	if b.locallyOccupied(meeting) {
		reply = "occupied"
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.closed {
		_ = m.Respond([]byte(reply))
	}
}

// Local registrations, including admission before ACTIVE, are independent of
// the Origin's projected roster and remote heartbeat expiry.
func (b *Bus) locallyOccupied(meeting string) bool {
	b.mu.Lock()
	if len(b.sessions[meeting]) == 0 {
		b.mu.Unlock()
		return false
	}
	locals := make([]*LocalSession, 0, len(b.sessions[meeting]))
	for _, s := range b.sessions[meeting] {
		locals = append(locals, s)
	}
	b.mu.Unlock()
	for _, s := range locals {
		s.mu.Lock()
		occupied := !s.closed
		s.mu.Unlock()
		if occupied {
			return true
		}
	}
	return false
}

func (b *Bus) SetRoomFactory(ensure func(context.Context, string) (func(), error)) {
	b.mu.Lock()
	b.ensure = ensure
	b.mu.Unlock()
}
func (b *Bus) BindRoom(meeting string) *Authority {
	a := NewAuthority(meeting)
	b.mu.Lock()
	b.rooms[meeting] = &roomBinding{authority: a, peers: make(map[string]*peerFence), remote: make(map[string]time.Time)}
	b.sessions[meeting] = make(map[string]*LocalSession)
	b.mu.Unlock()
	return a
}
func (b *Bus) UnbindRoom(meeting string, a *Authority) {
	b.mu.Lock()
	var locals map[string]*LocalSession
	if r := b.rooms[meeting]; r != nil && r.authority == a {
		delete(b.rooms, meeting)
		locals = b.sessions[meeting]
		delete(b.sessions, meeting)
	}
	b.mu.Unlock()
	for _, s := range locals {
		s.Close()
	}
	a.Close()
}
func (b *Bus) endRoom(meeting string) {
	b.mu.Lock()
	r := b.rooms[meeting]
	if r != nil {
		r.ended = true
	}
	locals := make([]*LocalSession, 0, len(b.sessions[meeting]))
	for _, s := range b.sessions[meeting] {
		locals = append(locals, s)
	}
	b.mu.Unlock()
	if r != nil {
		r.controlMu.Lock()
		r.authority.End()
		r.controlMu.Unlock()
	}
	for _, s := range locals {
		s.mu.Lock()
		s.ended = true
		s.State.Permissions = MediaPermissions{}
		if s.apply != nil {
			s.State.Confirmed = s.apply(s.State.Permissions)
			s.State.Applied = s.State.Permissions
		}
		v := s.last
		v.Error = "meeting_ended"
		if s.send != nil {
			s.send(v)
		}
		s.mu.Unlock()
	}
	if r != nil {
		epoch, revision, states := r.authority.view()
		b.project(meeting, controlEnvelope{Version: 1, Meeting: meeting, Epoch: epoch, Revision: revision, Sessions: states, Ended: true})
	}
}
func (b *Bus) HasRemote(meeting string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	r := b.rooms[meeting]
	if r == nil {
		return false
	}
	now := time.Now()
	for _, last := range r.remote {
		if now.Sub(last) < 20*time.Second {
			return true
		}
	}
	return false
}
func (b *Bus) Close() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	close(b.stop)
	b.mu.Unlock()
	b.nc.Close()
	b.workers.Wait()
}

var errAdmissionDenied = errors.New("forbidden")

func (b *Bus) admission(ctx context.Context, meeting, user, join string) (Admission, error) {
	var a Admission
	if !b.nc.IsConnected() {
		return a, errors.New("authority_unavailable")
	}
	data, _ := json.Marshal(struct {
		Version int    `json:"version"`
		Meeting string `json:"meeting_id"`
		User    string `json:"user_id"`
		Join    string `json:"join_id"`
		Node    string `json:"node_id"`
	}{1, meeting, user, join, b.node})
	reply, err := b.nc.RequestWithContext(ctx, "roomctl.api.admit."+b.node, data)
	if err != nil {
		return a, err
	}
	if bytes.Equal(reply.Data, []byte("denied")) {
		return a, errAdmissionDenied
	}
	if json.Unmarshal(reply.Data, &a) != nil || a.Version != 1 || a.Meeting != meeting || a.User != user || a.Join != join || a.Node != b.node || !ValidID(a.Origin) || a.Generation == 0 {
		return a, errors.New("authority_unavailable")
	}
	return a, nil
}

// Admit runs before RoomManager duplicate handling. It fences stale joins and
// SIDs at the authority before any existing local transport can be replaced.
func (b *Bus) Admit(ctx context.Context, meeting, user, join, sid string) error {
	if !ValidID(meeting) || !ValidID(user) || !ValidID(join) || !participantSID(sid) {
		return errors.New("forbidden")
	}
	b.reconcileMu.Lock()
	defer b.reconcileMu.Unlock()
	a, err := b.admission(ctx, meeting, user, join)
	if err != nil {
		return err
	}
	reply, err := b.exchange(ctx, a.Origin, controlEnvelope{Version: 1, Op: "admit", Meeting: meeting, Admission: &a, SID: sid})
	if err != nil {
		return err
	}
	if reply.Error != "" {
		return errors.New(reply.Error)
	}
	s := &LocalSession{bus: b, State: SessionState{Admission: a, SID: sid}, epoch: reply.Epoch, revision: reply.Revision}
	b.mu.Lock()
	if r := b.rooms[meeting]; r == nil || r.ended {
		b.mu.Unlock()
		return errors.New("meeting_ended")
	}
	if b.sessions[meeting] == nil {
		b.sessions[meeting] = make(map[string]*LocalSession)
	}
	old := b.sessions[meeting][user]
	if old != nil && old.State.Admission.Generation > a.Generation {
		b.mu.Unlock()
		return errors.New("stale_session")
	}
	if old != nil && old.State.SID == sid {
		s = old
	} else {
		b.sessions[meeting][user] = s
	}
	if room := b.rooms[meeting]; room != nil {
		room.origin = a.Origin
		room.epoch = reply.Epoch
	}
	b.mu.Unlock()
	if old != nil && old != s {
		old.mu.Lock()
		old.closed = true
		old.mu.Unlock()
	}
	b.project(meeting, reply)
	return nil
}
func (b *Bus) Attach(meeting, user, sid string, apply func(MediaPermissions) bool, send func(ControlSnapshot)) *LocalSession {
	b.mu.Lock()
	s := b.sessions[meeting][user]
	room := b.rooms[meeting]
	ended := room == nil || room.ended
	b.mu.Unlock()
	if s == nil || ended {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.ended || s.State.SID != sid {
		return nil
	}
	s.apply = apply
	s.send = send
	s.State.Active = true
	s.State.Confirmed = apply(s.State.Permissions)
	s.State.Applied = s.State.Permissions
	go b.reconcile()
	return s
}

// CancelAdmission is exact-SID rollback for any join that fails before ACTIVE.
func (b *Bus) CancelAdmission(meeting, user, sid string) {
	b.mu.Lock()
	s := b.sessions[meeting][user]
	b.mu.Unlock()
	if s != nil && s.State.SID == sid {
		s.Close()
	}
}
func (s *LocalSession) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.State.Active = false
	s.mu.Unlock()
	b := s.bus
	b.mu.Lock()
	if b.sessions[s.State.Admission.Meeting][s.State.Admission.User] == s {
		delete(b.sessions[s.State.Admission.Meeting], s.State.Admission.User)
	}
	b.mu.Unlock()
	go b.reconcile()
}

// SubmitControl bounds each transport to one in-flight authority operation.
func (s *LocalSession) SubmitControl(data []byte) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	if s.requestBusy {
		s.mu.Unlock()
		r, _ := parseControl(data)
		s.failure(r.ID, "authority_unavailable")
		return
	}
	s.requestBusy = true
	s.mu.Unlock()
	payload := append([]byte(nil), data...)
	go func() { defer func() { s.mu.Lock(); s.requestBusy = false; s.mu.Unlock() }(); s.Control(payload) }()
}
func (s *LocalSession) Control(data []byte) {
	r, err := parseControl(data)
	if err != nil {
		s.failure(r.ID, "invalid_request")
		return
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	if s.ended {
		s.mu.Unlock()
		s.failure(r.ID, "meeting_ended")
		return
	}
	a, sid, epoch := s.State.Admission, s.State.SID, s.epoch
	s.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	response, err := s.bus.exchange(ctx, a.Origin, controlEnvelope{Version: 1, Op: "control", Meeting: a.Meeting, User: a.User, SID: sid, Epoch: epoch, Request: &r})
	if err != nil {
		s.failure(r.ID, "authority_unavailable")
		return
	}
	s.bus.project(a.Meeting, response)
	s.respond(snapshot(response.Epoch, response.Revision, response.Sessions, a.User, sid, r.ID, response.Error))
}
func (s *LocalSession) respond(v ControlSnapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed && s.send != nil {
		if v.Epoch != s.epoch || v.Revision < s.revision {
			id, code := v.ID, v.Error
			v = s.last
			v.ID = id
			v.Error = code
		}
		s.send(v)
	}
}
func (s *LocalSession) failure(id, code string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed && s.send != nil {
		v := s.last
		v.Version = 1
		v.ID = id
		v.Error = code
		s.send(v)
	}
}
func (b *Bus) exchange(ctx context.Context, node string, q controlEnvelope) (controlEnvelope, error) {
	b.mu.Lock()
	b.sequence++
	q.Sequence = b.sequence
	q.Instance = b.instance
	b.mu.Unlock()
	if !b.nc.IsConnected() {
		return controlEnvelope{}, errors.New("authority_unavailable")
	}
	if node == b.node {
		return b.process(ctx, b.node, q)
	}
	raw, _ := json.Marshal(q)
	m, err := b.nc.RequestWithContext(ctx, "roomctl."+node+".from."+b.node, raw)
	if err != nil {
		return controlEnvelope{}, err
	}
	var response controlEnvelope
	if json.Unmarshal(m.Data, &response) != nil || response.Version != 1 || response.Meeting != q.Meeting {
		return response, errors.New("authority_unavailable")
	}
	return response, nil
}
func (b *Bus) handle(m *nats.Msg) {
	prefix := "roomctl." + b.node + ".from."
	source := strings.TrimPrefix(m.Subject, prefix)
	if !strings.HasPrefix(m.Subject, prefix) || !ValidID(source) || len(m.Data) > 1024*1024 {
		return
	}
	var q controlEnvelope
	if json.Unmarshal(m.Data, &q) != nil || q.Version != 1 || !ValidID(q.Meeting) {
		return
	}
	if q.Op == "projection" {
		// A push can neither establish authority nor change a room's epoch.
		// Only admission/reconciliation can do that. project fences each SID
		// and revision against delayed pushes and concurrent request replies.
		b.mu.Lock()
		r := b.rooms[q.Meeting]
		trusted := r != nil && r.origin == source && r.epoch == q.Epoch && !r.ended
		b.mu.Unlock()
		if trusted && q.Epoch != "" && q.Revision != 0 && len(q.Sessions) != 0 && q.Error == "" {
			b.project(q.Meeting, q)
		}
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	response, err := b.process(ctx, source, q)
	if err != nil {
		response = controlEnvelope{Version: 1, Meeting: q.Meeting, Error: "authority_unavailable"}
	}
	raw, _ := json.Marshal(response)
	_ = m.Respond(raw)
}
func (b *Bus) process(ctx context.Context, source string, q controlEnvelope) (controlEnvelope, error) {
	b.mu.Lock()
	r := b.rooms[q.Meeting]
	ensure := b.ensure
	b.mu.Unlock()
	if r == nil && (q.Op == "admit" || q.Op == "reconcile") {
		if ensure == nil {
			return controlEnvelope{}, errors.New("authority_unavailable")
		}
		release, err := ensure(ctx, q.Meeting)
		if err != nil {
			return controlEnvelope{}, err
		}
		defer release()
		b.mu.Lock()
		r = b.rooms[q.Meeting]
		b.mu.Unlock()
	}
	out := controlEnvelope{Version: 1, Meeting: q.Meeting}
	if r == nil {
		out.Error = "stale_revision"
		return out, nil
	}
	r.controlMu.Lock()
	defer r.controlMu.Unlock()
	a := r.authority
	// Incarnation and sequence fence timed-out, delayed full rosters. A new
	// process is established only by fresh API-verified admission.
	f := r.peers[source]
	if f == nil {
		f = &peerFence{retired: make(map[string]bool)}
		r.peers[source] = f
	}
	fenced := false
	if !ValidID(q.Instance) || q.Sequence == 0 {
		out.Error = "forbidden"
		fenced = true
	}
	if !fenced && q.Op == "control" && f.instance != q.Instance {
		out.Error = "stale_session"
		fenced = true
	}
	if !fenced && q.Op != "control" {
		if f.retired[q.Instance] || f.instance == q.Instance && q.Sequence <= f.sequence {
			out.Error = "stale_revision"
			fenced = true
		}
		if f.instance != "" && f.instance != q.Instance && q.Op != "admit" {
			out.Error = "stale_session"
			fenced = true
		}
	}
	if fenced {
		out.Epoch, out.Revision, out.Sessions = a.view()
		return out, nil
	}
	switch q.Op {
	case "admit":
		ad := q.Admission
		if ad == nil || ad.Meeting != q.Meeting || ad.Node != source || ad.Origin != b.node || !ValidID(ad.User) || !ValidID(ad.Join) || ad.Generation == 0 || !participantSID(q.SID) {
			out.Error = "forbidden"
			break
		}
		out.Error = a.admit(*ad, q.SID)
		if out.Error == "" {
			if f.instance != "" && f.instance != q.Instance {
				f.retired[f.instance] = true
			}
			f.instance = q.Instance
			f.sequence = q.Sequence
		}
	case "reconcile":
		for _, s := range q.Sessions {
			ad := s.Admission
			if ad.Meeting != q.Meeting || ad.Node != source || ad.Origin != b.node || !ValidID(ad.User) || !ValidID(ad.Join) || ad.Generation == 0 || !participantSID(s.SID) {
				out.Error = "forbidden"
				break
			}
		}
		if out.Error != "" {
			break
		}
		// A new Origin epoch must be rebuilt by Edge re-admission through its own
		// API subject, never by trusting its old projection as room authority.
		if q.Epoch != a.Epoch {
			out.Error = "stale_revision"
			break
		}
		f.sequence = q.Sequence
		a.reconcile(source, q.Sessions)
	case "control":
		if q.Request == nil {
			out.Error = "invalid_request"
		} else {
			raw, _ := json.Marshal(q.Request)
			if _, err := parseControl(raw); err != nil {
				out.Error = "invalid_request"
			} else {
				out.Error = a.command(source, q.User, q.SID, q.Epoch, *q.Request)
			}
		}
	default:
		out.Error = "invalid_request"
	}
	out.Epoch, out.Revision, out.Sessions = a.view()
	a.mu.Lock()
	out.Ended = a.ended
	a.mu.Unlock()
	if source != b.node && out.Error == "" {
		active := false
		for _, s := range out.Sessions {
			if s.Admission.Node == source && (s.Active || q.Op == "admit" && out.Error == "") {
				active = true
				break
			}
		}
		b.mu.Lock()
		if active {
			r.remote[source] = time.Now()
		} else {
			delete(r.remote, source)
		}
		b.mu.Unlock()
	}
	b.distribute(r, source, out)
	return out, nil
}

// Called under controlMu. The requesting Edge gets the same view in its reply;
// other connected edges need not wait for their next periodic reconciliation.
func (b *Bus) distribute(r *roomBinding, source string, v controlEnvelope) {
	b.project(v.Meeting, v)
	if v.Error != "" || v.Revision <= r.lastPushed {
		return
	}
	r.lastPushed = v.Revision
	var targets []string
	b.mu.Lock()
	for node := range r.remote {
		if node != source {
			targets = append(targets, node)
		}
	}
	b.mu.Unlock()
	if len(targets) == 0 {
		return
	}
	v.Op = "projection"
	raw, err := json.Marshal(v)
	if err != nil {
		return
	}
	for _, node := range targets {
		// Core is best effort. The periodic full exchange repairs missed pushes.
		_ = b.nc.Publish("roomctl."+node+".from."+b.node, raw)
	}
}

func (b *Bus) project(meeting string, v controlEnvelope) {
	b.mu.Lock()
	locals := make([]*LocalSession, 0, len(b.sessions[meeting]))
	for _, s := range b.sessions[meeting] {
		locals = append(locals, s)
	}
	b.mu.Unlock()
	for _, s := range locals {
		s.mu.Lock()
		if s.closed || v.Epoch == "" || s.epoch != v.Epoch || v.Revision < s.revision {
			s.mu.Unlock()
			continue
		}
		var current *SessionState
		for i := range v.Sessions {
			if v.Sessions[i].Admission.User == s.State.Admission.User && v.Sessions[i].SID == s.State.SID {
				current = &v.Sessions[i]
				break
			}
		}
		if current == nil {
			if s.apply != nil {
				s.apply(MediaPermissions{})
			}
			s.closed = true
			if s.send != nil {
				s.send(snapshot(v.Epoch, v.Revision, v.Sessions, s.State.Admission.User, s.State.SID, "", "stale_session"))
			}
			s.mu.Unlock()
			continue
		}
		s.epoch, s.revision = v.Epoch, v.Revision
		s.ended = s.ended || v.Ended
		s.State.Permissions = current.Permissions
		if s.ended {
			s.State.Permissions = MediaPermissions{}
		}
		if s.apply != nil && (!s.State.Confirmed || s.State.Applied != s.State.Permissions) {
			if s.apply(s.State.Permissions) {
				s.State.Applied = s.State.Permissions
				s.State.Confirmed = true
			}
		}
		code := ""
		if s.ended {
			code = "meeting_ended"
		}
		s.last = snapshot(v.Epoch, v.Revision, v.Sessions, s.State.Admission.User, s.State.SID, "", code)
		if s.send != nil {
			s.send(s.last)
		}
		s.mu.Unlock()
	}
}
func (b *Bus) reconcile() {
	b.reconcileMu.Lock()
	defer b.reconcileMu.Unlock()
	type roomSync struct {
		binding       *roomBinding
		origin, epoch string
		locals        []*LocalSession
	}
	b.mu.Lock()
	rooms := make(map[string]*roomSync, len(b.rooms))
	for meeting, r := range b.rooms {
		x := &roomSync{binding: r, origin: r.origin, epoch: r.epoch}
		for _, s := range b.sessions[meeting] {
			x.locals = append(x.locals, s)
		}
		rooms[meeting] = x
	}
	b.mu.Unlock()
	// Never acquire a transport lock while holding the registry mutex:
	// SetPermission callbacks enter RTC room locks.
	for meeting, r := range rooms {
		if r.origin == "" {
			continue
		}
		states := make([]SessionState, 0, len(r.locals))
		for _, s := range r.locals {
			s.mu.Lock()
			if !s.closed && s.epoch == r.epoch {
				states = append(states, s.State)
			}
			s.mu.Unlock()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		v, err := b.exchange(ctx, r.origin, controlEnvelope{Version: 1, Op: "reconcile", Meeting: meeting, Epoch: r.epoch, Sessions: states})
		cancel()
		if err != nil {
			continue
		}
		if v.Ended {
			b.endRoom(meeting)
			continue
		}
		if v.Epoch != "" && v.Error == "stale_revision" {
			r.epoch = v.Epoch
			b.mu.Lock()
			if b.rooms[meeting] == r.binding {
				r.binding.epoch = v.Epoch
			}
			b.mu.Unlock()
		}
		if v.Epoch == r.epoch && v.Error == "" {
			b.project(meeting, v)
		}
		// Each transport independently remains pending until its own admission
		// is revalidated and reserved in this exact new Origin epoch. Partial
		// recovery never depends on map iteration order.
		for _, s := range r.locals {
			s.mu.Lock()
			if s.closed || s.epoch == r.epoch {
				s.mu.Unlock()
				continue
			}
			state := s.State
			s.mu.Unlock()
			ad := state.Admission
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			fresh, e := b.admission(ctx, meeting, ad.User, ad.Join)
			var rebuilt controlEnvelope
			if e == nil && fresh == ad {
				rebuilt, e = b.exchange(ctx, r.origin, controlEnvelope{Version: 1, Op: "admit", Meeting: meeting, Admission: &fresh, SID: state.SID})
			}
			cancel()
			if errors.Is(e, errAdmissionDenied) || rebuilt.Error == "stale_session" {
				b.retire(meeting, ad.User, state.SID)
				continue
			}
			if e != nil || fresh != ad || rebuilt.Error != "" || rebuilt.Epoch != r.epoch {
				continue
			}
			s.mu.Lock()
			if !s.closed && s.State.SID == state.SID {
				s.epoch = rebuilt.Epoch
				s.revision = 0
			}
			s.mu.Unlock()
			b.project(meeting, rebuilt)
		}
	}
	// Local participants and remote liveness share the same exact-session fencing.
	b.mu.Lock()
	bindings := make(map[string]*roomBinding, len(b.rooms))
	for k, v := range b.rooms {
		bindings[k] = v
	}
	b.mu.Unlock()
	for _, r := range bindings {
		r.authority.mu.Lock()
		nodes := make(map[string]bool)
		for _, s := range r.authority.sessions {
			if s.Active {
				nodes[s.Admission.Node] = true
			}
		}
		r.authority.mu.Unlock()
		for node := range nodes {
			if node == b.node {
				continue
			}
			r.controlMu.Lock()
			b.mu.Lock()
			expired := time.Since(r.remote[node]) > 20*time.Second
			if expired {
				delete(r.remote, node)
			}
			b.mu.Unlock()
			if expired {
				r.authority.reconcile(node, nil)
				epoch, revision, states := r.authority.view()
				b.distribute(r, node, controlEnvelope{Version: 1, Meeting: r.authority.Meeting, Epoch: epoch, Revision: revision, Sessions: states})
			}
			r.controlMu.Unlock()
		}
	}
}
func (b *Bus) retire(meeting, user, sid string) {
	b.mu.Lock()
	s := b.sessions[meeting][user]
	b.mu.Unlock()
	if s == nil {
		return
	}
	s.mu.Lock()
	if !s.closed && s.State.SID == sid {
		if s.apply != nil {
			s.apply(MediaPermissions{})
		}
		if s.send != nil {
			v := s.last
			v.Error = "stale_session"
			s.send(v)
		}
	}
	s.mu.Unlock()
	s.Close()
}
func (b *Bus) run() {
	defer b.workers.Done()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-b.stop:
			return
		case <-ticker.C:
			if b.nc.IsConnected() {
				b.reconcile()
			}
		}
	}
}
