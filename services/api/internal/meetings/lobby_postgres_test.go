package meetings

import (
	"context"
	"crypto/rand"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jackc/pgx/v5/pgxpool"
)

type lobbyPlacement struct {
	fail   bool
	starts int
}

func (p *lobbyPlacement) Start(context.Context, string) (string, error) {
	p.starts++
	if p.fail {
		return "", errors.New("capacity")
	}
	return "origin", nil
}
func (*lobbyPlacement) RecorderNode(root string) string { return root }
func (*lobbyPlacement) Join(context.Context, string, string, string, JoinIdentity) (Connection, error) {
	return Connection{}, errors.New("unexpected join")
}

func lobbyAvailable(t *testing.T, l *Lobby, previous uint32) uint32 {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		l.mu.Lock()
		ready, pid := l.available, l.listenPID
		l.mu.Unlock()
		if ready && pid != previous {
			return pid
		}
		select {
		case <-deadline.C:
			t.Fatal("LISTEN did not become available")
			return 0
		case <-tick.C:
		}
	}
}

func TestGuestLobbyPostgres(t *testing.T) {
	databaseURL := os.Getenv("TEST_PERMISSION_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("requires explicitly supplied disposable migrated PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.RuntimeParams["role"] = "api"
	config.MaxConns = 1
	runtime, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	id, other, failed, owner := "lobby_"+rand.Text(), "lobby_"+rand.Text(), "lobby_"+rand.Text(), "owner_"+rand.Text()
	ownerless, created := "lobby_"+rand.Text(), "lobby_"+rand.Text()
	defer func() {
		if _, err := admin.Exec(context.Background(), `DELETE FROM meetings WHERE meeting_id=ANY($1::text[])`, []string{id, other, failed, ownerless, created}); err != nil {
			t.Error(err)
		}
	}()
	for _, fixture := range []struct{ id, owner string }{{id, owner}, {other, "outsider"}, {failed, owner}} {
		if _, err := admin.Exec(ctx, `INSERT INTO meetings(meeting_id,title,owner_user_id) VALUES ($1,'Lobby test',$2)`, fixture.id, fixture.owner); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := admin.Exec(ctx, `INSERT INTO meetings(meeting_id,title) VALUES ($1,'Ownerless lobby')`, ownerless); err != nil {
		t.Fatal(err)
	}
	principals := map[string]Principal{"host": {UserID: owner, Organizer: true}, "guest": {UserID: "guest_" + rand.Text(), MeetingID: id}, "other": {UserID: "outsider", Organizer: true}}
	verify := func(token string) (Principal, time.Time, error) {
		p, ok := principals[token]
		if !ok {
			return Principal{}, time.Time{}, errors.New("invalid")
		}
		return p, time.Now().Add(time.Hour), nil
	}
	first, second := NewLobby(ctx, runtime, verify), NewLobby(ctx, runtime, verify)
	defer first.Close()
	defer second.Close()
	lobbyAvailable(t, first, 0)
	pid := lobbyAvailable(t, second, 0)
	s := httptest.NewServer(second)
	defer s.Close()
	clients := map[string]*websocket.Conn{}
	for _, token := range []string{"host", "guest", "other"} {
		c := lobbyDial(t, s)
		lobbyAuth(t, c, token)
		clients[token] = c
	}
	placement := &lobbyPlacement{}
	h := &handler{db: runtime, placement: placement, authenticate: func(*http.Request) (Principal, error) { return principals["host"], nil }}
	request := func(meetingID, action string, status int) {
		t.Helper()
		r := httptest.NewRequest("POST", "/", strings.NewReader(`{}`)).WithContext(ctx)
		r.SetPathValue("meeting_id", meetingID)
		w := httptest.NewRecorder()
		h.wrap(h.changeState(action))(w, r)
		if w.Code != status {
			t.Fatalf("%s status=%d body=%s", action, w.Code, w.Body)
		}
	}
	// Both notifications are committed on the same connection. Every client gets
	// a known visible sync, making earlier unexpected events observable without
	// timing-dependent negative reads that would poison a Gorilla connection.
	barrier := func() {
		t.Helper()
		if _, err := admin.Exec(ctx, `SELECT pg_notify('vks_lobby',$1),pg_notify('vks_lobby',$2)`, "created:"+id, "created:"+other); err != nil {
			t.Fatal(err)
		}
		for _, token := range []string{"host", "guest", "other"} {
			lobbyWant(t, clients[token], lobbyEvent{Type: "sync"})
		}
	}
	// The INSERT trigger is also delivered only to the actual owner.
	if _, err := admin.Exec(ctx, `INSERT INTO meetings(meeting_id,title,owner_user_id) VALUES ($1,'Created while watching',$2)`, created, owner); err != nil {
		t.Fatal(err)
	}
	lobbyWant(t, clients["host"], lobbyEvent{Type: "sync"})
	barrier()
	// An UPDATE is invisible before commit, and a rollback publishes nothing.
	tx, err := admin.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE meetings SET meeting_state='cancelled' WHERE meeting_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	barrier()
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	barrier()
	placement.fail = true
	request(failed, "start", 503)
	placement.fail = false
	barrier()
	request(id, "start", 200)
	for _, token := range []string{"host", "guest"} {
		lobbyWant(t, clients[token], lobbyEvent{Type: "state", MeetingID: id, State: "live"})
	}
	barrier()
	request(id, "start", 200)
	barrier()
	if placement.starts != 2 {
		t.Fatalf("placement calls=%d", placement.starts)
	}
	// Unrelated updates, malformed payloads and ownerless rows cannot broadcast.
	if _, err := admin.Exec(ctx, `UPDATE meetings SET title='Changed' WHERE meeting_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	for _, payload := range []string{"live:" + id, "state:invalid!", "state:missing_" + rand.Text(), "created:", "created:" + ownerless, "state:" + ownerless} {
		if _, err := admin.Exec(ctx, `SELECT pg_notify('vks_lobby',$1)`, payload); err != nil {
			t.Fatal(err)
		}
	}
	barrier()
	request(id, "end", 200)
	for _, token := range []string{"host", "guest"} {
		lobbyWant(t, clients[token], lobbyEvent{Type: "state", MeetingID: id, State: "ended"})
	}
	barrier()
	// Cancellation of another meeting is visible only to its own owner.
	h.authenticate = func(*http.Request) (Principal, error) { return principals["other"], nil }
	request(other, "cancel", 200)
	lobbyWant(t, clients["other"], lobbyEvent{Type: "state", MeetingID: other, State: "cancelled"})
	barrier()
	// Break just the second process's dedicated session, not a pooled connection.
	var terminated bool
	if err := admin.QueryRow(ctx, `SELECT pg_terminate_backend($1)`, pid).Scan(&terminated); err != nil || !terminated {
		t.Fatalf("terminate=%v %v", terminated, err)
	}
	for _, token := range []string{"host", "guest", "other"} {
		lobbyClosed(t, clients[token], 1013)
		clients[token].Close()
	}
	lobbyAvailable(t, second, pid)
	for _, token := range []string{"host", "guest", "other"} {
		c := lobbyDial(t, s)
		lobbyAuth(t, c, token)
		clients[token] = c
	}
	// The reconnect sync is a signal to re-read the real committed projection.
	h.authenticate = func(*http.Request) (Principal, error) { return principals["guest"], nil }
	r := httptest.NewRequest("GET", "/", nil).WithContext(ctx)
	r.SetPathValue("meeting_id", id)
	w := httptest.NewRecorder()
	h.wrap(h.get)(w, r)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"meeting_state":"ended"`) {
		t.Fatalf("reconnect projection=%d %s", w.Code, w.Body)
	}
	barrier()
	// Exhaust the runtime pool, not PostgreSQL itself: the <=3s projection
	// deadline must take the channel down and recover via a fresh LISTEN.
	second.mu.Lock()
	projectionPID := second.listenPID
	second.mu.Unlock()
	held, err := runtime.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release()
	if _, err := admin.Exec(ctx, `SELECT pg_notify('vks_lobby',$1)`, "state:"+id); err != nil {
		held.Release()
		t.Fatal(err)
	}
	for _, token := range []string{"host", "guest", "other"} {
		lobbyClosed(t, clients[token], 1013)
		clients[token].Close()
	}
	held.Release()
	lobbyAvailable(t, second, projectionPID)
	for _, token := range []string{"host", "guest", "other"} {
		c := lobbyDial(t, s)
		lobbyAuth(t, c, token)
		clients[token] = c
	}
	second.Close()
	for _, token := range []string{"host", "guest", "other"} {
		lobbyClosed(t, clients[token], 1001)
	}
}
