package meetings

import (
	"context"
	"crypto/rand"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"dipl/api/internal/mediaresource"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type expiryFixture struct {
	t              *testing.T
	ctx            context.Context
	admin, runtime *pgxpool.Pool
	ids            []string
}

func newExpiryFixture(t *testing.T) *expiryFixture {
	t.Helper()
	url := os.Getenv("TEST_PERMISSION_DATABASE_URL")
	if url == "" {
		t.Skip("requires explicitly supplied disposable migrated PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		admin.Close()
		t.Fatal(err)
	}
	config.ConnConfig.RuntimeParams["role"] = "api"
	config.MaxConns = 4
	runtime, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		admin.Close()
		t.Fatal(err)
	}
	f := &expiryFixture{t: t, ctx: ctx, admin: admin, runtime: runtime}
	t.Cleanup(func() {
		_, err := admin.Exec(context.Background(), `DELETE FROM meetings WHERE meeting_id=ANY($1::text[])`, f.ids)
		if err != nil {
			t.Error(err)
		}
		runtime.Close()
		admin.Close()
	})
	return f
}

func (f *expiryFixture) add(kind, state string, created, started time.Time, version int64) string {
	f.t.Helper()
	id := "expiry_" + rand.Text()
	f.ids = append(f.ids, id)
	_, err := f.admin.Exec(f.ctx, `INSERT INTO meetings(meeting_id,title,owner_user_id,owner_kind,meeting_state,
		created_at,started_at,root_node_id,entry_version)
		VALUES($1,'Expiry test',$2,$3,$4,$5,CASE WHEN $4='live' THEN $6::timestamptz ELSE NULL END,
		CASE WHEN $4='live' THEN 'origin' ELSE NULL END,$7)`,
		id, "owner_"+rand.Text(), kind, state, created, started, version)
	if err != nil {
		f.t.Fatal(err)
	}
	return id
}

func (f *expiryFixture) state(id string) string {
	f.t.Helper()
	var state string
	if err := f.admin.QueryRow(f.ctx, `SELECT meeting_state FROM meetings WHERE meeting_id=$1`, id).Scan(&state); err != nil {
		f.t.Fatal(err)
	}
	return state
}

func (f *expiryFixture) exec(query string, args ...any) {
	f.t.Helper()
	if _, err := f.admin.Exec(f.ctx, query, args...); err != nil {
		f.t.Fatal(err)
	}
}

func TestExpiryPostgresDeadlineBoundaries(t *testing.T) {
	f := newExpiryFixture(t)
	var cutoff time.Time
	if err := f.admin.QueryRow(f.ctx, `SELECT statement_timestamp()`).Scan(&cutoff); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"", "account", "anonymous"} {
		for _, state := range []string{"scheduled", "live"} {
			for _, offset := range []time.Duration{-time.Microsecond, 0, time.Microsecond} {
				t.Run(kind+"/"+state+"/"+offset.String(), func(t *testing.T) {
					created := cutoff.Add(-24 * time.Hour).Add(offset)
					started := cutoff.Add(-3 * time.Hour).Add(offset)
					id := f.add(kind, state, created, started, 1)
					if _, err := expireDeadlines(f.ctx, f.runtime, &cutoff); err != nil {
						t.Fatal(err)
					}
					want := state
					if kind == "anonymous" && offset <= 0 {
						if state == "scheduled" {
							want = "cancelled"
						} else {
							want = "ended"
						}
					}
					if got := f.state(id); got != want {
						t.Fatalf("state=%s want %s", got, want)
					}
					// Later test cases must not act on this case's still-active row.
					f.exec(`DELETE FROM meetings WHERE meeting_id=$1`, id)
				})
			}
		}
	}
	// Starting at 23:59 grants a full three hours from start, not from creation.
	started := cutoff.Add(-time.Hour)
	id := f.add("anonymous", "live", started.Add(-23*time.Hour-59*time.Minute), started, 1)
	before := started.Add(3*time.Hour - time.Microsecond)
	if _, err := expireDeadlines(f.ctx, f.runtime, &before); err != nil {
		t.Fatal(err)
	}
	if f.state(id) != "live" {
		t.Fatal("live deadline was measured from creation")
	}
	at := started.Add(3 * time.Hour)
	if _, err := expireDeadlines(f.ctx, f.runtime, &at); err != nil {
		t.Fatal(err)
	}
	var ended time.Time
	var duration int64
	if err := f.admin.QueryRow(f.ctx, `SELECT ended_at,duration_ms FROM meetings WHERE meeting_id=$1`, id).Scan(&ended, &duration); err != nil {
		t.Fatal(err)
	}
	if ended.Before(started) || duration != ended.Sub(started).Milliseconds() {
		t.Fatalf("ended=%v duration=%d", ended, duration)
	}
	if n, err := expireDeadlines(f.ctx, f.runtime, &at); err != nil || n != 0 {
		t.Fatalf("repeat=%d %v", n, err)
	}
}

func TestExpiryPostgresExpiredAdmissionAndHTTPGuards(t *testing.T) {
	f := newExpiryFixture(t)
	now := time.Now().UTC()
	id := f.add("anonymous", "live", now.Add(-26*time.Hour), now.Add(-3*time.Hour), 0)
	tx, err := f.runtime.Begin(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = insertParticipant(f.ctx, tx, id, "guest", "edge", "join", false, ""); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(f.ctx); err != nil {
		t.Fatal(err)
	}
	req := f.candidate(id, "guest", "join", "edge")
	if _, err := NewSessionStore(f.runtime, &testMedia{}).Claim(f.ctx, req); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("expired admission=%v", err)
	}
	var version int64
	if err = f.admin.QueryRow(f.ctx, `SELECT entry_version FROM meetings WHERE meeting_id=$1`, id).Scan(&version); err != nil || version != 0 {
		t.Fatalf("failed admission changed version: %d %v", version, err)
	}
	placement := &admissionPlacement{node: "edge"}
	issues := 0
	h := &handler{db: f.runtime, placement: placement, issue: func(Principal) (string, error) { issues++; return "token", nil }, authenticate: func(*http.Request) (Principal, error) { return Principal{UserID: "guest", MeetingID: id}, nil }}
	for _, guest := range []bool{false, true} {
		body := `{}`
		if guest {
			body = `{"display_name":"Guest"}`
		}
		r := httptest.NewRequest("POST", "/", strings.NewReader(body)).WithContext(f.ctx)
		r.SetPathValue("meeting_id", id)
		w := httptest.NewRecorder()
		if guest {
			h.guest(w, r)
		} else {
			h.wrap(h.join)(w, r)
		}
		if w.Code != 409 || issues != 0 || placement.joins != 0 {
			t.Fatalf("expired HTTP code=%d body=%s signs=%d joins=%d", w.Code, w.Body, issues, placement.joins)
		}
	}
	// Deadlines do not consult occupancy, even when every SFU is unreachable.
	if _, err = expireDeadlines(f.ctx, f.runtime, nil); err != nil {
		t.Fatal(err)
	}
	if f.state(id) != "ended" {
		t.Fatal("deadline waited for occupancy")
	}
}

func TestExpiryPostgresConfirmationVersionAndRollback(t *testing.T) {
	f := newExpiryFixture(t)
	now := time.Now().UTC()
	id := f.add("account", "live", now, now, 0)
	tx, err := f.runtime.Begin(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = insertParticipant(f.ctx, tx, id, "guest", "edge", "join", false, ""); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(f.ctx); err != nil {
		t.Fatal(err)
	}
	req := f.candidate(id, "guest", "join", "edge")
	media := &testMedia{rooms: map[string]mediaresource.Room{"origin": {}, "edge": {}}}
	store := NewSessionStore(f.runtime, media)
	stale := req
	stale.SessionID = "stale"
	if _, err := store.Claim(f.ctx, stale); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("stale claim=%v", err)
	}
	attempt, err := store.Claim(f.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if err = attempt.Bind(f.ctx, "PA_first"); err != nil {
		t.Fatal(err)
	}
	if err = attempt.Finish(f.ctx); err != nil {
		t.Fatal(err)
	}
	attempt, err = store.Claim(f.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if err = attempt.Bind(f.ctx, "PA_second"); err != nil {
		t.Fatal(err)
	}
	if err = attempt.Finish(f.ctx); err != nil {
		t.Fatal(err)
	}
	var version int64
	if err = f.admin.QueryRow(f.ctx, `SELECT entry_version FROM meetings WHERE meeting_id=$1`, id).Scan(&version); err != nil || version != 2 {
		t.Fatalf("version=%d error=%v", version, err)
	}
	// A brief visit entirely between polls invalidates the existing countdown.
	m := occupancyMeeting{id: id, origin: "origin", version: 1}
	if reset, err := endEmptyMeeting(f.ctx, f.runtime, m); err != nil || !reset || f.state(id) != "live" {
		t.Fatalf("old version closed room: reset=%v err=%v", reset, err)
	}
}

func TestExpiryPostgresAllKindsThreeMinutes(t *testing.T) {
	f := newExpiryFixture(t)
	start := time.Now().UTC()
	b := &testMedia{rooms: map[string]mediaresource.Room{"origin": {}, "edge": {}, "old": {}}}
	var ids []string
	for _, kind := range []string{"", "account", "anonymous"} {
		id := f.add(kind, "live", start, start, 1)
		ids = append(ids, id)
		f.exec(`INSERT INTO meeting_lifecycle_deliveries(meeting_id,node_id) VALUES($1,'origin'),($1,'edge'),($1,'old')`, id)
	}
	unadmitted := f.add("anonymous", "live", start, start, 0)
	state := map[string]emptyObservation{}
	for seconds := 0; seconds <= 175; seconds += 5 {
		if err := checkEmptyMeetings(f.ctx, f.runtime, b, state, expiryClock(start.Add(time.Duration(seconds)*time.Second))); err != nil {
			t.Fatal(err)
		}
	}
	if err := checkEmptyMeetings(f.ctx, f.runtime, b, state, expiryClock(start.Add(179*time.Second))); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if f.state(id) != "live" {
			t.Fatal("closed before 180 seconds")
		}
	}
	if err := checkEmptyMeetings(f.ctx, f.runtime, b, state, expiryClock(start.Add(180*time.Second))); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if f.state(id) != "ended" {
			t.Fatalf("%s did not close", id)
		}
		var pending int
		if err := f.admin.QueryRow(f.ctx, `SELECT count(*) FROM meeting_lifecycle_deliveries WHERE meeting_id=$1 AND pending`, id).Scan(&pending); err != nil || pending != 3 {
			t.Fatalf("pending=%d %v", pending, err)
		}
		var valid bool
		if err := f.admin.QueryRow(f.ctx, `SELECT ended_at>=started_at AND duration_ms=floor(extract(epoch FROM ended_at-started_at)*1000)::bigint FROM meetings WHERE meeting_id=$1`, id).Scan(&valid); err != nil || !valid {
			t.Fatalf("invalid end timestamps: %v", err)
		}
	}
	placement := &admissionPlacement{node: "edge"}
	h := &handler{db: f.runtime, placement: placement, authenticate: func(*http.Request) (Principal, error) { return Principal{UserID: "guest", MeetingID: ids[0]}, nil }}
	r := httptest.NewRequest("POST", "/", strings.NewReader(`{}`)).WithContext(f.ctx)
	r.SetPathValue("meeting_id", ids[0])
	w := httptest.NewRecorder()
	h.wrap(h.join)(w, r)
	if w.Code != 409 || placement.joins != 0 {
		t.Fatalf("ended room issued admission: %d %d", w.Code, placement.joins)
	}
	if f.state(unadmitted) != "live" {
		t.Fatal("meeting without first confirmed admission was closed")
	}
}

func TestExpiryPostgresPendingAttemptBlocksEmptyEnd(t *testing.T) {
	f := newExpiryFixture(t)
	now := time.Now()
	id := f.add("account", "live", now, now, 0)
	media := &testMedia{rooms: map[string]mediaresource.Room{"origin": {}, "edge": {}}}
	store := NewSessionStore(f.runtime, media)
	req := f.candidate(id, "person", "pending_empty_guard", "edge")
	a, err := store.Claim(f.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Abort(context.Background())
	f.exec(`UPDATE meetings SET join_until=clock_timestamp()-interval '1 second' WHERE meeting_id=$1`, id)
	var version int64
	if err = f.admin.QueryRow(f.ctx, `SELECT entry_version FROM meetings WHERE meeting_id=$1`, id).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if reset, err := endEmptyMeeting(f.ctx, f.runtime, occupancyMeeting{id: id, origin: "origin", version: version}); err != nil || !reset || f.state(id) != "live" {
		t.Fatalf("pending opener not protected: reset=%v err=%v", reset, err)
	}
	state := map[string]emptyObservation{id: {emptySince: now.Add(-180 * time.Second), lastProbe: now.Add(-5 * time.Second), entryVersion: version}}
	if err = checkEmptyMeetings(f.ctx, f.runtime, media, state, expiryClock(now)); err != nil {
		t.Fatal(err)
	}
	if len(state) != 0 || len(media.calls) != 0 {
		t.Fatal("unsettled API attempt was probed as empty")
	}
	if err = a.Bind(f.ctx, "PA_pending_guard"); err != nil {
		t.Fatal(err)
	}
	if err = a.Finish(f.ctx); err != nil {
		t.Fatal(err)
	}
	if reset, err := endEmptyMeeting(f.ctx, f.runtime, occupancyMeeting{id: id, origin: "origin", version: version}); err != nil || !reset || f.state(id) != "ended" {
		t.Fatalf("settled absent opener retained meeting: reset=%v err=%v", reset, err)
	}
}

func TestExpiryPostgresTracklessAndUnavailableResetCountdown(t *testing.T) {
	f := newExpiryFixture(t)
	now := time.Now()
	id := f.add("account", "live", now, now, 1)
	f.exec(`INSERT INTO meeting_lifecycle_deliveries(meeting_id,node_id) VALUES($1,'origin'),($1,'edge')`, id)
	media := &testMedia{rooms: map[string]mediaresource.Room{"origin": {}, "edge": {Exists: true, Participants: []mediaresource.Participant{{UserID: "person", SessionID: "session", SID: "PA_trackless", State: "active"}}}}}
	old := emptyObservation{emptySince: now.Add(-180 * time.Second), lastProbe: now.Add(-5 * time.Second), entryVersion: 1}
	state := map[string]emptyObservation{id: old}
	if err := checkEmptyMeetings(f.ctx, f.runtime, media, state, expiryClock(now)); err != nil {
		t.Fatal(err)
	}
	if len(state) != 0 || f.state(id) != "live" {
		t.Fatal("trackless Edge person did not reset empty observation")
	}
	media.rooms["edge"] = mediaresource.Room{}
	media.errors = map[string]error{"edge": context.DeadlineExceeded}
	state[id] = old
	if err := checkEmptyMeetings(f.ctx, f.runtime, media, state, expiryClock(now)); err != nil {
		t.Fatal(err)
	}
	if len(state) != 0 || f.state(id) != "live" {
		t.Fatal("unavailable Edge counted as empty")
	}
	media.errors = nil
	if err := checkEmptyMeetings(f.ctx, f.runtime, media, state, expiryClock(now)); err != nil {
		t.Fatal(err)
	}
	if state[id].emptySince != now || f.state(id) != "live" {
		t.Fatal("recovered observation reused stale evidence")
	}
}

func TestExpiryPostgresJoinLeaseAndCompetingWorkers(t *testing.T) {
	f := newExpiryFixture(t)
	now := time.Now().UTC()
	id := f.add("account", "live", now, now, 1)
	f.exec(`UPDATE meetings SET join_until=statement_timestamp()+interval '1 minute' WHERE meeting_id=$1`, id)
	m := occupancyMeeting{id: id, origin: "origin", version: 1}
	if reset, err := endEmptyMeeting(f.ctx, f.runtime, m); err != nil || reset || f.state(id) != "live" {
		t.Fatalf("join lease ignored: %v %v", reset, err)
	}
	f.exec(`UPDATE meetings SET join_until=statement_timestamp()-interval '1 microsecond' WHERE meeting_id=$1`, id)
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for range 2 {
		wg.Add(1)
		go func() { defer wg.Done(); _, err := endEmptyMeeting(f.ctx, f.runtime, m); errs <- err }()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	var ended time.Time
	if err := f.admin.QueryRow(f.ctx, `SELECT ended_at FROM meetings WHERE meeting_id=$1`, id).Scan(&ended); err != nil {
		t.Fatal(err)
	}
	if reset, err := endEmptyMeeting(f.ctx, f.runtime, m); err != nil || !reset {
		t.Fatalf("manual/concurrent end=%v %v", reset, err)
	}
	var repeated time.Time
	if err := f.admin.QueryRow(f.ctx, `SELECT ended_at FROM meetings WHERE meeting_id=$1`, id).Scan(&repeated); err != nil || !ended.Equal(repeated) {
		t.Fatal("repeated end changed timestamp")
	}
}

func TestExpiryPostgresCleanupBoundsAndLocks(t *testing.T) {
	f := newExpiryFixture(t)
	// Committed, locked rows must be skipped by the other cleanup transaction.
	bucket := "expiry_" + rand.Text()
	locked := bucket + "_locked"
	f.exec(`INSERT INTO web_limits(bucket,subject,window_start,used) VALUES($1,decode('01','hex'),statement_timestamp()-interval '1 year',1)`, locked)
	f.exec(`INSERT INTO web_sessions(session_id,secret_hash,expires_at) VALUES($1,decode(md5($1)||md5('secret'||$1),'hex'),statement_timestamp()-interval '1 year')`, locked)
	defer func() {
		_, _ = f.admin.Exec(context.Background(), `DELETE FROM web_limits WHERE bucket=$1`, locked)
		_, _ = f.admin.Exec(context.Background(), `DELETE FROM web_sessions WHERE session_id=$1`, locked)
	}()
	lock, err := f.admin.Begin(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(context.Background())
	if _, err = lock.Exec(f.ctx, `SELECT 1 FROM web_limits WHERE bucket=$1 FOR UPDATE`, locked); err != nil {
		t.Fatal(err)
	}
	if _, err = lock.Exec(f.ctx, `SELECT 1 FROM web_sessions WHERE session_id=$1 FOR UPDATE`, locked); err != nil {
		t.Fatal(err)
	}
	// Roll back the global cleanup so unrelated expired fixtures remain intact.
	tx, err := f.admin.Begin(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(f.ctx, `INSERT INTO web_limits(bucket,subject,window_start,used)
		SELECT $1,decode(lpad(to_hex(n),8,'0'),'hex'),statement_timestamp()-interval '2 hours',1 FROM generate_series(1,501) n`, bucket); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(f.ctx, `INSERT INTO web_sessions(session_id,secret_hash,expires_at)
		SELECT $1||n::text,decode(md5($1||n::text)||md5('secret'||$1||n::text),'hex'),statement_timestamp()-interval '2 hours' FROM generate_series(1,501) n`, bucket); err != nil {
		t.Fatal(err)
	}
	fresh := "fresh_" + rand.Text()
	if _, err = tx.Exec(f.ctx, `INSERT INTO web_limits(bucket,subject,window_start,used) VALUES($1,decode('02','hex'),statement_timestamp(),1)`, fresh); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(f.ctx, `INSERT INTO web_sessions(session_id,secret_hash,expires_at) VALUES($1,decode(md5($1)||md5('secret'||$1),'hex'),statement_timestamp()+interval '1 hour')`, fresh); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(f.ctx, `SET LOCAL ROLE api`); err != nil {
		t.Fatal(err)
	}
	cleanExpiryRows(f.ctx, tx)
	var limits, sessions int
	if err = tx.QueryRow(f.ctx, `SELECT count(*) FROM web_limits WHERE bucket=$1`, bucket).Scan(&limits); err != nil {
		t.Fatal(err)
	}
	if err = tx.QueryRow(f.ctx, `SELECT count(*) FROM web_sessions WHERE session_id LIKE $1 AND session_id<>$2`, bucket+"%", locked).Scan(&sessions); err != nil {
		t.Fatal(err)
	}
	// Existing expired rows may occupy part of the batch, but neither deletion
	// can exceed 500, and repeated cleanup must eventually reach our last row.
	if limits < 1 || sessions < 1 || limits > 501 || sessions > 501 {
		t.Fatalf("unbounded cleanup: limits=%d sessions=%d", limits, sessions)
	}
	for pass := 0; (limits > 0 || sessions > 0) && pass < 10; pass++ {
		cleanExpiryRows(f.ctx, tx)
		if err = tx.QueryRow(f.ctx, `SELECT count(*) FROM web_limits WHERE bucket=$1`, bucket).Scan(&limits); err != nil {
			t.Fatal(err)
		}
		if err = tx.QueryRow(f.ctx, `SELECT count(*) FROM web_sessions WHERE session_id LIKE $1 AND session_id<>$2`, bucket+"%", locked).Scan(&sessions); err != nil {
			t.Fatal(err)
		}
	}
	if limits != 0 || sessions != 0 {
		t.Fatalf("cleanup did not drain expired fixtures: %d %d", limits, sessions)
	}
	var retained int
	if err = tx.QueryRow(f.ctx, `SELECT (SELECT count(*) FROM web_limits WHERE bucket=$1)+(SELECT count(*) FROM web_sessions WHERE session_id=$1)`, locked).Scan(&retained); err != nil || retained != 2 {
		t.Fatalf("locked expiry rows were deleted: %d %v", retained, err)
	}
	if err = tx.QueryRow(f.ctx, `SELECT (SELECT count(*) FROM web_limits WHERE bucket=$1)+(SELECT count(*) FROM web_sessions WHERE session_id=$1)`, fresh).Scan(&retained); err != nil || retained != 2 {
		t.Fatalf("unexpired rows were deleted: %d %v", retained, err)
	}
}

func TestExpiryPostgresEndNotificationAfterCommit(t *testing.T) {
	f := newExpiryFixture(t)
	listener, err := f.admin.Acquire(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Release()
	if _, err = listener.Exec(f.ctx, `LISTEN vks_lobby`); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	id := f.add("account", "live", now, now, 1)
	// Drain creation using a committed notification barrier, not a timed absence.
	barrier := "expiry_barrier_" + rand.Text()
	f.exec(`SELECT pg_notify('vks_lobby',$1)`, barrier)
	for {
		n, err := listener.Conn().WaitForNotification(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n.Payload == barrier {
			break
		}
	}
	tx, err := f.runtime.Begin(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err = updateMeetingState(f.ctx, tx, id, "ended", "", ""); err != nil {
		t.Fatal(err)
	}
	f.exec(`SELECT pg_notify('vks_lobby',$1)`, barrier)
	for {
		n, err := listener.Conn().WaitForNotification(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n.Payload == "state:"+id {
			t.Fatal("state event preceded commit")
		}
		if n.Payload == barrier {
			break
		}
	}
	if f.state(id) != "live" {
		t.Fatal("uncommitted state visible to another session")
	}
	if err = tx.Commit(f.ctx); err != nil {
		t.Fatal(err)
	}
	f.exec(`SELECT pg_notify('vks_lobby',$1)`, barrier)
	events := 0
	for {
		n, err := listener.Conn().WaitForNotification(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n.Payload == "state:"+id {
			events++
		}
		if n.Payload == barrier {
			break
		}
	}
	if events != 1 {
		t.Fatalf("committed transitions=%d", events)
	}
	if _, err = endEmptyMeeting(f.ctx, f.runtime, occupancyMeeting{id: id, version: 1}); err != nil {
		t.Fatal(err)
	}
	f.exec(`SELECT pg_notify('vks_lobby',$1)`, barrier)
	for {
		n, err := listener.Conn().WaitForNotification(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n.Payload == "state:"+id {
			t.Fatal("repeat emitted another transition")
		}
		if n.Payload == barrier {
			break
		}
	}
}

func TestExpiryPostgresAnonymousStartWindowAndRepeat(t *testing.T) {
	f := newExpiryFixture(t)
	now := time.Now().UTC()
	expired := f.add("anonymous", "scheduled", now.Add(-24*time.Hour), time.Time{}, 0)
	valid := f.add("anonymous", "scheduled", now.Add(-23*time.Hour-59*time.Minute), time.Time{}, 0)
	placement := &admissionPlacement{node: "edge"}
	h := &handler{db: f.runtime, placement: placement}
	start := func(id string) error {
		t.Helper()
		var owner string
		if err := f.admin.QueryRow(f.ctx, `SELECT owner_user_id FROM meetings WHERE meeting_id=$1`, id).Scan(&owner); err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest("POST", "/", strings.NewReader(`{}`)).WithContext(f.ctx)
		r.SetPathValue("meeting_id", id)
		return h.changeState("start")(httptest.NewRecorder(), r, Principal{SessionKind: "anonymous", UserID: owner, MeetingID: id})
	}
	if err := start(expired); !errors.Is(err, invalidState) || placement.starts != 0 {
		t.Fatalf("expired start=%v placements=%d", err, placement.starts)
	}
	issues := 0
	h.issue = func(Principal) (string, error) { issues++; return "token", nil }
	r := httptest.NewRequest("POST", "/", strings.NewReader(`{"display_name":"Guest"}`)).WithContext(f.ctx)
	r.SetPathValue("meeting_id", expired)
	w := httptest.NewRecorder()
	h.guest(w, r)
	if w.Code != 409 || issues != 0 {
		t.Fatalf("expired scheduled guest=%d issues=%d", w.Code, issues)
	}
	if err := start(valid); err != nil {
		t.Fatal(err)
	}
	var first time.Time
	if err := f.admin.QueryRow(f.ctx, `SELECT started_at FROM meetings WHERE meeting_id=$1`, valid).Scan(&first); err != nil {
		t.Fatal(err)
	}
	if err := start(valid); err != nil {
		t.Fatal(err)
	}
	var second time.Time
	if err := f.admin.QueryRow(f.ctx, `SELECT started_at FROM meetings WHERE meeting_id=$1`, valid).Scan(&second); err != nil || !first.Equal(second) || placement.starts != 1 {
		t.Fatalf("repeat extended start: first=%v second=%v placements=%d err=%v", first, second, placement.starts, err)
	}
	before := first.Add(3*time.Hour - time.Microsecond)
	if _, err := expireDeadlines(f.ctx, f.runtime, &before); err != nil {
		t.Fatal(err)
	}
	if f.state(valid) != "live" {
		t.Fatal("late start lost its full three-hour window")
	}
}

func TestExpiryPostgresWorkerIndependentOfMedia(t *testing.T) {
	f := newExpiryFixture(t)
	now := time.Now().UTC()
	scheduled := f.add("anonymous", "scheduled", now.Add(-24*time.Hour), time.Time{}, 0)
	live := f.add("anonymous", "live", now.Add(-26*time.Hour), now.Add(-3*time.Hour), 1)
	f.exec(`INSERT INTO meeting_lifecycle_deliveries(meeting_id,node_id) VALUES($1,'origin'),($1,'edge')`, live)
	listener, err := f.admin.Acquire(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Release()
	if _, err = listener.Exec(f.ctx, `LISTEN vks_lobby`); err != nil {
		t.Fatal(err)
	}
	media := &testMedia{inspectHook: func(context.Context, string, string) (mediaresource.Room, error) {
		return mediaresource.Room{}, context.DeadlineExceeded
	}}
	stop := StartMeetingExpiry(f.ctx, f.runtime, media)
	defer stop()
	seen := map[string]bool{}
	for len(seen) < 2 {
		n, err := listener.Conn().WaitForNotification(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n.Payload == "state:"+scheduled || n.Payload == "state:"+live {
			seen[n.Payload] = true
		}
	}
	stop()
	if f.state(scheduled) != "cancelled" || f.state(live) != "ended" {
		t.Fatal("worker waited on media")
	}
	var pending int
	if err = f.admin.QueryRow(f.ctx, `SELECT count(*) FROM meeting_lifecycle_deliveries WHERE meeting_id=$1 AND pending`, live).Scan(&pending); err != nil || pending != 2 {
		t.Fatalf("lost deliveries: %d %v", pending, err)
	}
}

func TestExpiryPostgresDeadlineBatchSkipsLockedRows(t *testing.T) {
	f := newExpiryFixture(t)
	now := time.Now().UTC()
	locked := f.add("anonymous", "scheduled", now.Add(-48*time.Hour), time.Time{}, 0)
	for range 33 {
		f.add("anonymous", "scheduled", now.Add(-25*time.Hour), time.Time{}, 0)
	}
	lock, err := f.admin.Begin(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(context.Background())
	if _, err = lock.Exec(f.ctx, `SELECT 1 FROM meetings WHERE meeting_id=$1 FOR UPDATE`, locked); err != nil {
		t.Fatal(err)
	}
	n, err := expireDeadlines(f.ctx, f.runtime, &now)
	if err != nil || n != 32 {
		t.Fatalf("first batch=%d error=%v", n, err)
	}
	if f.state(locked) != "scheduled" {
		t.Fatal("locked row was changed")
	}
	n, err = expireDeadlines(f.ctx, f.runtime, &now)
	if err != nil || n != 1 {
		t.Fatalf("second batch=%d error=%v", n, err)
	}
	if err = lock.Rollback(f.ctx); err != nil {
		t.Fatal(err)
	}
	n, err = expireDeadlines(f.ctx, f.runtime, &now)
	if err != nil || n != 1 || f.state(locked) != "cancelled" {
		t.Fatalf("unlocked deadline not recovered: %d %v", n, err)
	}
}

type expiryLockDB struct {
	sessionDB
	beforeLock chan struct{}
}
type expiryLockTx struct {
	pgx.Tx
	beforeLock chan struct{}
}

func (db expiryLockDB) BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
	tx, err := db.sessionDB.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return expiryLockTx{tx, db.beforeLock}, nil
}
func (tx expiryLockTx) QueryRow(ctx context.Context, query string, args ...any) pgx.Row {
	if strings.Contains(query, "FOR UPDATE") {
		close(tx.beforeLock)
	}
	return tx.Tx.QueryRow(ctx, query, args...)
}

func TestExpiryPostgresConfirmationRechecksLockedDeadline(t *testing.T) {
	f := newExpiryFixture(t)
	now := time.Now().UTC()
	id := f.add("anonymous", "live", now.Add(-24*time.Hour), now.Add(-time.Hour), 0)
	tx, err := f.runtime.Begin(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = insertParticipant(f.ctx, tx, id, "guest", "edge", "join", false, ""); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(f.ctx); err != nil {
		t.Fatal(err)
	}
	lock, err := f.admin.Begin(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(context.Background())
	// Move the deadline while holding the row. Confirmation must inspect the
	// committed deadline after acquiring it, not an earlier statement snapshot.
	if _, err = lock.Exec(f.ctx, `UPDATE meetings SET started_at=statement_timestamp()-interval '3 hours' WHERE meeting_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	ready := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		store := &SessionStore{db: expiryLockDB{f.runtime, ready}, media: &testMedia{}}
		_, err := store.Claim(f.ctx, SessionRequest{MeetingID: id, NodeID: "edge", RootID: "origin", RootStartedAt: 1, UserID: "guest", SessionID: "join", TokenExpiresAt: time.Now().Add(time.Minute)})
		done <- err
	}()
	select {
	case <-ready:
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	if err = lock.Commit(f.ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("expired admission=%v", err)
		}
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	var version int64
	if err = f.admin.QueryRow(f.ctx, `SELECT entry_version FROM meetings WHERE meeting_id=$1`, id).Scan(&version); err != nil || version != 0 {
		t.Fatalf("denied admission incremented version: %d %v", version, err)
	}
}
