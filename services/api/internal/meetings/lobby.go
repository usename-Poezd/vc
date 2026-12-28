package meetings

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"dipl/api/internal/identifier"

	"github.com/gorilla/websocket"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const lobbyExpired = 4401

type lobbyEvent struct {
	Type      string `json:"type"`
	MeetingID string `json:"meeting_id,omitempty"`
	State     string `json:"meeting_state,omitempty"`
}

// Lobby owns one PostgreSQL LISTEN session and the process's lobby sockets.
// A socket never consumes a pool connection while waiting for changes.
type Lobby struct {
	ctx    context.Context
	cancel context.CancelFunc
	db     *pgxpool.Pool
	verify func(string) (Principal, time.Time, error)
	// gate serializes upgrades with shutdown, independently of the hub lock.
	gate      sync.Mutex
	mu        sync.Mutex
	closed    bool
	available bool
	listenPID uint32
	clients   map[*lobbyClient]struct{}
	owners    map[string]map[*lobbyClient]struct{}
	meetings  map[string]map[*lobbyClient]struct{}
	wg        sync.WaitGroup
}

type lobbyClient struct {
	conn      *websocket.Conn
	sessionID string
	principal Principal
	expires   time.Time
	queue     chan lobbyEvent
	ready     chan struct{}
	done      chan struct{}
	once      sync.Once
	code      int
}

func (c *lobbyClient) stop(code int) {
	c.once.Do(func() { c.code = code; close(c.done) })
}

// NewLobby starts the dedicated listener. Handshakes remain unavailable until LISTEN succeeds.
func NewLobby(parent context.Context, db *pgxpool.Pool, verify func(string) (Principal, time.Time, error)) *Lobby {
	ctx, cancel := context.WithCancel(parent)
	l := &Lobby{ctx: ctx, cancel: cancel, db: db, verify: verify,
		clients: make(map[*lobbyClient]struct{}), owners: make(map[string]map[*lobbyClient]struct{}), meetings: make(map[string]map[*lobbyClient]struct{})}
	l.wg.Add(1)
	go func() { defer l.wg.Done(); l.listen() }()
	return l
}

func lobbyOrigin(r *http.Request) bool {
	origins := r.Header.Values("Origin")
	if len(origins) != 1 || origins[0] == "" {
		return false
	}
	u, err := url.Parse(origins[0])
	if err != nil || u.Opaque != "" || u.User != nil || u.Host == "" || u.Host != r.Host || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(origins[0], "#") {
		return false
	}
	if u.Scheme == "https" {
		return true
	}
	if u.Scheme != "http" {
		return false
	}
	return loopbackHost(u.Hostname())
}

func loopbackHost(host string) bool {
	return host == "localhost" || net.ParseIP(host).IsLoopback()
}

func (l *Lobby) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.Method != http.MethodGet || r.URL.Path != "/v1/lobby" || r.URL.RawQuery != "" || r.URL.ForceQuery {
		writeError(w, invalidRequest)
		return
	}
	if !lobbyOrigin(r) {
		writeError(w, forbidden)
		return
	}
	l.gate.Lock()
	l.mu.Lock()
	available := l.available && !l.closed && l.ctx.Err() == nil
	l.mu.Unlock()
	if !available {
		l.gate.Unlock()
		writeError(w, unavailable)
		return
	}
	upgrader := websocket.Upgrader{CheckOrigin: lobbyOrigin}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		l.gate.Unlock()
		return
	}
	c := &lobbyClient{conn: conn, queue: make(chan lobbyEvent, 32), ready: make(chan struct{}), done: make(chan struct{})}
	l.mu.Lock()
	l.clients[c] = struct{}{}
	l.wg.Add(2)
	l.mu.Unlock()
	l.gate.Unlock()
	go func() { defer l.wg.Done(); l.write(c) }()
	defer l.wg.Done()
	defer l.remove(c)
	conn.SetReadLimit(8192)
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	// Gorilla's default ping/close handlers write control frames from the reader.
	// All outbound frames here are owned by the writer instead.
	conn.SetPingHandler(func(string) error { c.stop(websocket.ClosePolicyViolation); return errors.New("unexpected ping") })
	conn.SetCloseHandler(func(code int, _ string) error { c.stop(websocket.CloseNormalClosure); return nil })
	kind, data, err := conn.ReadMessage()
	if err != nil {
		c.stop(lobbyReadCode(err))
		return
	}
	if kind != websocket.TextMessage || !utf8.Valid(data) {
		c.stop(websocket.ClosePolicyViolation)
		return
	}
	var typ, token, id string
	var p Principal
	var exp time.Time
	switch {
	case permissionObject(data, map[string]any{"type": &typ, "token": &token}) && typ == "auth":
		p, exp, err = l.verify(token)
	case permissionObject(data, map[string]any{"type": &typ, "session_id": &id}) && typ == "session" && identifier.Valid(id):
		// Revocation can arrive between the database snapshot and subscription.
		l.mu.Lock()
		c.sessionID = id
		l.mu.Unlock()
		ctx, cancel := context.WithTimeout(l.ctx, 5*time.Second)
		p, exp, err = resolveSession(ctx, l.db, r, id)
		cancel()
		if err != nil && !errors.Is(err, unauthenticated) {
			c.stop(websocket.CloseTryAgainLater)
			return
		}
	default:
		c.stop(websocket.ClosePolicyViolation)
		return
	}
	if err != nil || !exp.After(time.Now()) || !identifier.Valid(p.UserID) || (p.MeetingID != "" && !identifier.Valid(p.MeetingID)) {
		c.stop(lobbyExpired)
		return
	}
	l.mu.Lock()
	if !l.available || l.closed || l.ctx.Err() != nil {
		l.mu.Unlock()
		c.stop(websocket.CloseTryAgainLater)
		return
	}
	select {
	case <-c.done:
		l.mu.Unlock()
		return
	default:
	}
	c.principal, c.expires = p, exp
	// Enqueue sync before indexing, under the same lock used by dispatch.
	c.queue <- lobbyEvent{Type: "sync"}
	if p.canCreate() {
		lobbyIndex(l.owners, p.UserID, c)
	} else if p.MeetingID != "" {
		lobbyIndex(l.meetings, p.MeetingID, c)
	}
	close(c.ready)
	l.mu.Unlock()
	_ = conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	conn.SetPongHandler(func(string) error { return conn.SetReadDeadline(time.Now().Add(60 * time.Second)) })
	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			c.stop(lobbyReadCode(err))
			return
		}
		c.stop(websocket.ClosePolicyViolation)
		return
	}
}

func lobbyReadCode(err error) int {
	if errors.Is(err, websocket.ErrReadLimit) {
		return websocket.CloseMessageTooBig
	}
	return websocket.ClosePolicyViolation
}

func lobbyIndex(index map[string]map[*lobbyClient]struct{}, key string, c *lobbyClient) {
	if index[key] == nil {
		index[key] = make(map[*lobbyClient]struct{})
	}
	index[key][c] = struct{}{}
}

func (l *Lobby) remove(c *lobbyClient) {
	c.stop(websocket.CloseNormalClosure)
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.clients, c)
	remove := func(index map[string]map[*lobbyClient]struct{}, key string) {
		delete(index[key], c)
		if len(index[key]) == 0 {
			delete(index, key)
		}
	}
	if c.principal.canCreate() {
		remove(l.owners, c.principal.UserID)
	} else if c.principal.MeetingID != "" {
		remove(l.meetings, c.principal.MeetingID)
	}
}

func (l *Lobby) write(c *lobbyClient) {
	defer c.conn.Close()
	defer func() {
		_ = c.conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(c.code, ""), time.Now().Add(5*time.Second))
	}()
	select {
	case <-c.ready:
	case <-c.done:
		return
	case <-l.ctx.Done():
		c.stop(websocket.CloseGoingAway)
		return
	}
	expiry := time.NewTimer(time.Until(c.expires))
	defer expiry.Stop()
	ping := time.NewTicker(20 * time.Second)
	defer ping.Stop()
	for {
		select {
		case <-c.done:
			return
		case <-l.ctx.Done():
			c.stop(websocket.CloseGoingAway)
			return
		case <-expiry.C:
			c.stop(lobbyExpired)
			return
		case event := <-c.queue:
			if !c.expires.After(time.Now()) {
				c.stop(lobbyExpired)
				return
			}
			select {
			case <-c.done:
				return
			default:
			}
			_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := c.conn.WriteJSON(event); err != nil {
				c.stop(websocket.CloseInternalServerErr)
				return
			}
		case <-ping.C:
			if !c.expires.After(time.Now()) {
				c.stop(lobbyExpired)
				return
			}
			if err := c.conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second)); err != nil {
				c.stop(websocket.CloseInternalServerErr)
				return
			}
		}
	}
}

func (l *Lobby) dispatch(prefix string, m meeting) {
	if m.owner == nil {
		return
	}
	event := lobbyEvent{Type: "sync"}
	if prefix == "state" {
		event = lobbyEvent{Type: "state", MeetingID: m.ID, State: m.States.Meeting}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	send := func(c *lobbyClient) {
		if !m.readable(c.principal) {
			return
		}
		if !c.expires.After(time.Now()) {
			c.stop(lobbyExpired)
			return
		}
		select {
		case <-c.done:
			return
		default:
		}
		select {
		case c.queue <- event:
		default:
			c.stop(websocket.CloseTryAgainLater)
		}
	}
	for c := range l.owners[*m.owner] {
		send(c)
	}
	for c := range l.meetings[m.ID] {
		send(c)
	}
}

func (l *Lobby) unavailable() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.available = false
	l.listenPID = 0
	for c := range l.clients {
		c.stop(websocket.CloseTryAgainLater)
	}
}

func (l *Lobby) listen() {
	defer l.unavailable()
	delay := time.Second
	for l.ctx.Err() == nil {
		err := l.listenSession(&delay)
		l.unavailable()
		if err == nil || l.ctx.Err() != nil {
			return
		}
		timer := time.NewTimer(delay)
		select {
		case <-l.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		delay *= 2
		if delay > 15*time.Second {
			delay = 15 * time.Second
		}
	}
}

func (l *Lobby) listenSession(delay *time.Duration) error {
	ctx, cancel := context.WithTimeout(l.ctx, 3*time.Second)
	conn, err := pgx.ConnectConfig(ctx, l.db.Config().ConnConfig.Copy())
	if err == nil {
		_, err = conn.Exec(ctx, "LISTEN vks_lobby")
	}
	cancel()
	if conn != nil {
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = conn.Close(ctx)
		}()
	}
	if err != nil {
		return err
	}
	*delay = time.Second
	l.mu.Lock()
	if !l.closed && l.ctx.Err() == nil {
		l.available = true
		l.listenPID = conn.PgConn().PID()
	}
	l.mu.Unlock()
	for {
		n, err := conn.WaitForNotification(l.ctx)
		if err != nil {
			return err
		}
		prefix, id, ok := strings.Cut(n.Payload, ":")
		if !ok || !identifier.Valid(id) {
			continue
		}
		if prefix == "revoked" {
			l.mu.Lock()
			for c := range l.clients {
				if c.sessionID == id {
					c.stop(lobbyExpired)
				}
			}
			l.mu.Unlock()
			continue
		}
		if prefix != "created" && prefix != "state" {
			continue
		}
		ctx, cancel := context.WithTimeout(l.ctx, 3*time.Second)
		var m meeting
		err = l.db.QueryRow(ctx, `SELECT meeting_id,owner_user_id,meeting_state,owner_kind FROM meetings WHERE meeting_id=$1`, id).Scan(&m.ID, &m.owner, &m.States.Meeting, &m.ownerKind)
		cancel()
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		l.dispatch(prefix, m)
	}
}

// Close closes even unauthenticated hijacked sockets and joins all lobby goroutines.
func (l *Lobby) Close() {
	l.gate.Lock()
	l.mu.Lock()
	l.closed = true
	l.available = false
	l.cancel()
	for c := range l.clients {
		c.stop(websocket.CloseGoingAway)
	}
	l.mu.Unlock()
	l.gate.Unlock()
	l.wg.Wait()
}
