package meetings

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"dipl/api/internal/mediaresource"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func mediaSessionsReplica(t *testing.T, f *expiryFixture, media MediaClient) *SessionStore {
	t.Helper()
	pool, err := pgxpool.NewWithConfig(f.ctx, f.runtime.Config().Copy())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return NewSessionStore(pool, media)
}

// Fill existing seats in one committed statement. Contenders below still use
// real Claim transactions through independently connected API-role pools.
func mediaSessionsFill(f *expiryFixture, meeting string, seats int) {
	f.t.Helper()
	f.exec(`WITH sessions AS (
		INSERT INTO meeting_media_sessions(session_id,meeting_id,user_id,node_id,root_id,root_started_at,
			is_host,default_microphone,default_camera,default_screen,expires_at,status,sid,recovery_until)
		SELECT $1||'_seat_'||n,$1,'seat_'||n,'origin','origin',1,false,false,false,false,
			clock_timestamp()+interval '1 minute','current','PA_seat_'||n,clock_timestamp()+interval '1 hour'
		FROM generate_series(1,$2::integer) n RETURNING meeting_id,user_id,session_id
	) INSERT INTO meeting_media_assignments(meeting_id,user_id,session_id)
	SELECT meeting_id,user_id,session_id FROM sessions`, meeting, seats)
}

func mediaSessionsCount(t *testing.T, f *expiryFixture, meeting string) int {
	t.Helper()
	var count int
	if err := f.admin.QueryRow(f.ctx, `SELECT count(*) FROM meeting_media_assignments WHERE meeting_id=$1`, meeting).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func mediaSessionsCurrent(t *testing.T, f *expiryFixture, request SessionRequest) string {
	t.Helper()
	var session string
	if err := f.admin.QueryRow(f.ctx, `SELECT session_id FROM meeting_media_assignments WHERE meeting_id=$1 AND user_id=$2`, request.MeetingID, request.UserID).Scan(&session); err != nil {
		t.Fatal(err)
	}
	return session
}

func mediaSessionsClaim(t *testing.T, f *expiryFixture, store *SessionStore, request SessionRequest, sid string) *Attempt {
	t.Helper()
	attempt, err := store.Claim(f.ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	// Always stop the lease monitor, including on an assertion failure.
	t.Cleanup(func() { _ = attempt.Finish(context.Background()) })
	if sid != "" {
		if err := attempt.Bind(f.ctx, sid); err != nil {
			t.Fatal(err)
		}
	}
	return attempt
}

func TestMediaSessionsPostgresAtomicLastSeatAcrossReplicas(t *testing.T) {
	f := newExpiryFixture(t)
	meeting := f.add("account", "live", time.Now(), time.Now(), 1)
	media := &testMedia{rooms: map[string]mediaresource.Room{"origin": {}}}
	stores := []*SessionStore{NewSessionStore(f.runtime, media), mediaSessionsReplica(t, f, media)}
	mediaSessionsFill(f, meeting, 511)

	const contenders = 512
	requests := make([]SessionRequest, contenders)
	for i := range requests {
		requests[i] = f.candidate(meeting, fmt.Sprintf("contender_%d", i), "session_"+rand.Text(), "origin")
	}
	type result struct {
		attempt *Attempt
		err     error
	}
	start := make(chan struct{})
	results := make(chan result, contenders)
	var ready sync.WaitGroup
	ready.Add(contenders)
	for i, request := range requests {
		go func(store *SessionStore, request SessionRequest) {
			ready.Done()
			<-start
			attempt, err := store.Claim(f.ctx, request)
			results <- result{attempt, err}
		}(stores[i%len(stores)], request)
	}
	ready.Wait()
	close(start)
	var winners []*Attempt
	var unexpected []error
	for range contenders {
		select {
		case result := <-results:
			if result.err == nil {
				winners = append(winners, result.attempt)
			} else if !errors.Is(result.err, noCapacity) {
				unexpected = append(unexpected, result.err)
			}
		case <-f.ctx.Done():
			t.Fatal(f.ctx.Err())
		}
	}
	for _, winner := range winners {
		t.Cleanup(func() { _ = winner.Finish(context.Background()) })
		if err := winner.Bind(f.ctx, "PA_last_seat"); err != nil {
			t.Fatal(err)
		}
	}
	if len(unexpected) != 0 || len(winners) != 1 {
		t.Fatalf("last seat: winners=%d unexpected errors=%v", len(winners), unexpected)
	}
	if got := mediaSessionsCount(t, f, meeting); got != 512 {
		t.Fatalf("assigned seats=%d, want 512", got)
	}
	if err := winners[0].Finish(f.ctx); err != nil {
		t.Fatal(err)
	}
	outsider := f.candidate(meeting, "after_full", "session_"+rand.Text(), "origin")
	if _, err := stores[1].Claim(f.ctx, outsider); !errors.Is(err, noCapacity) {
		t.Fatalf("full room accepted another user: %v", err)
	}
}

func TestMediaSessionsPostgresCompetingCandidatesCancelBeforeReplacement(t *testing.T) {
	f := newExpiryFixture(t)
	meeting := f.add("account", "live", time.Now(), time.Now(), 1)
	media := &testMedia{rooms: map[string]mediaresource.Room{"origin": {}}}
	first := NewSessionStore(f.runtime, media)
	second := mediaSessionsReplica(t, f, media)
	old := f.candidate(meeting, "same_user", "session_"+rand.Text(), "origin")
	oldAttempt := mediaSessionsClaim(t, f, first, old, "PA_old")
	media.rooms["origin"] = mediaresource.Room{Exists: true, Participants: []mediaresource.Participant{{UserID: old.UserID, SessionID: old.SessionID, SID: "PA_old", State: "active"}}}

	closing := make(chan struct{})
	releaseClose := make(chan struct{})
	var closeOnce, releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseClose) }) }
	t.Cleanup(release)
	media.closeHook = func(ctx context.Context, call mediaCall) error {
		if call != (mediaCall{"origin", meeting, old.UserID, old.SessionID, "PA_old"}) {
			return fmt.Errorf("closed wrong transport: %+v", call)
		}
		closeOnce.Do(func() { close(closing) })
		select {
		case <-releaseClose:
		case <-ctx.Done():
			return ctx.Err()
		}
		media.mu.Lock()
		media.rooms["origin"] = mediaresource.Room{Exists: true}
		media.mu.Unlock()
		return nil
	}
	oldFinished := make(chan error, 1)
	go func() {
		select {
		case <-oldAttempt.Context().Done():
			oldFinished <- oldAttempt.Finish(f.ctx)
		case <-f.ctx.Done():
			oldFinished <- f.ctx.Err()
		}
	}()
	replacement := f.candidate(meeting, old.UserID, "session_"+rand.Text(), "origin")
	type claimResult struct {
		attempt *Attempt
		err     error
	}
	claimed := make(chan claimResult, 1)
	go func() {
		attempt, err := second.Claim(f.ctx, replacement)
		claimed <- claimResult{attempt, err}
	}()
	select {
	case <-closing:
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	// The close hook is the Root cleanup barrier. While it is blocked, the
	// old worker has observed cancellation and another replica cannot switch.
	if oldAttempt.Context().Err() == nil {
		t.Fatal("replacement closed RTC before canceling its opening worker")
	}
	if err := oldAttempt.Check(f.ctx); err == nil {
		t.Fatal("revoked worker renewed its opening lease")
	}
	competing := f.candidate(meeting, old.UserID, "session_"+rand.Text(), "origin")
	if attempt, err := first.Claim(f.ctx, competing); !errors.Is(err, invalidState) {
		if attempt != nil {
			_ = attempt.Finish(f.ctx)
		}
		t.Fatalf("competing switch error=%v, want invalidState", err)
	}
	if got := mediaSessionsCount(t, f, meeting); got != 1 {
		t.Fatalf("same user reserved %d seats", got)
	}
	release()
	select {
	case err := <-oldFinished:
		if err != nil {
			t.Fatal(err)
		}
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	var next *Attempt
	select {
	case result := <-claimed:
		if result.err != nil {
			t.Fatal(result.err)
		}
		next = result.attempt
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	t.Cleanup(func() { _ = next.Finish(context.Background()) })
	media.mu.Lock()
	oldPublishers := len(media.rooms["origin"].Participants)
	media.rooms["origin"] = mediaresource.Room{Exists: true, Participants: []mediaresource.Participant{{UserID: old.UserID, SessionID: replacement.SessionID, SID: "PA_new", State: "active"}}}
	media.mu.Unlock()
	if oldPublishers != 0 {
		t.Fatal("replacement upstream opened before old publisher was removed")
	}
	if err := next.Bind(f.ctx, "PA_new"); err != nil {
		t.Fatal(err)
	}
	if got := mediaSessionsCurrent(t, f, replacement); got != replacement.SessionID {
		t.Fatalf("current session=%s, want replacement", got)
	}
	if _, err := first.Check(f.ctx, old); err == nil {
		t.Fatal("old session can resume after replacement")
	}
	if err := next.Finish(f.ctx); err != nil {
		t.Fatal(err)
	}
}

func TestMediaSessionsPostgresRejectedCandidateDoesNotDisplaceCurrent(t *testing.T) {
	f := newExpiryFixture(t)
	meeting := f.add("account", "live", time.Now(), time.Now(), 1)
	media := &testMedia{rooms: map[string]mediaresource.Room{"origin": {}}}
	store := NewSessionStore(f.runtime, media)
	current := f.candidate(meeting, "same_user", "session_"+rand.Text(), "origin")
	attempt := mediaSessionsClaim(t, f, store, current, "PA_current")
	if err := attempt.Finish(f.ctx); err != nil {
		t.Fatal(err)
	}
	stale := f.candidate(meeting, current.UserID, "session_"+rand.Text(), "origin")
	if _, err := store.Check(f.ctx, stale); err != nil {
		t.Fatal(err)
	}
	// This candidate passed Check, but another API issues a newer candidate
	// before Claim. The locked recheck must reject the stale decision.
	fresh := f.candidate(meeting, current.UserID, "session_"+rand.Text(), "origin")
	wrongNode, wrongRoot, wrongRootProcess, missingExpiry := fresh, fresh, fresh, fresh
	wrongNode.NodeID = "other"
	wrongRoot.RootID = "other"
	wrongRootProcess.RootStartedAt++
	missingExpiry.TokenExpiresAt = time.Time{}
	for name, request := range map[string]SessionRequest{"stale checked candidate": stale, "wrong route node": wrongNode, "wrong route root": wrongRoot, "wrong root process": wrongRootProcess, "missing verified token expiry": missingExpiry} {
		t.Run(name, func(t *testing.T) {
			claimed, err := store.Claim(f.ctx, request)
			if err == nil {
				_ = claimed.Finish(f.ctx)
				t.Fatal("invalid candidate claimed the current assignment")
			}
			if got := mediaSessionsCurrent(t, f, current); got != current.SessionID {
				t.Fatalf("failed Claim displaced current session: %s", got)
			}
			resume := current
			resume.Reconnect, resume.SID = true, "PA_current"
			if _, err := store.Check(f.ctx, resume); err != nil {
				t.Fatalf("failed Claim invalidated current resume: %v", err)
			}
		})
	}
	media.mu.Lock()
	defer media.mu.Unlock()
	if len(media.closes) != 0 || len(media.ends) != 0 {
		t.Fatalf("failed preconditions touched media: closes=%v ends=%v", media.closes, media.ends)
	}
}

func TestMediaSessionsPostgresLostCloseResponseRetainsFenceAndCapacity(t *testing.T) {
	f := newExpiryFixture(t)
	meeting := f.add("account", "live", time.Now(), time.Now(), 1)
	media := &testMedia{rooms: map[string]mediaresource.Room{"origin": {}}}
	store := NewSessionStore(f.runtime, media)
	replica := mediaSessionsReplica(t, f, media)
	old := f.candidate(meeting, "same_user", "session_"+rand.Text(), "origin")
	attempt := mediaSessionsClaim(t, f, store, old, "PA_old")
	if err := attempt.Finish(f.ctx); err != nil {
		t.Fatal(err)
	}
	mediaSessionsFill(f, meeting, 511)
	media.rooms["origin"] = mediaresource.Room{Exists: true, Participants: []mediaresource.Participant{{UserID: old.UserID, SessionID: old.SessionID, SID: "PA_old", State: "active"}}}
	lostResponse := errors.New("close applied but acknowledgement lost")
	media.closeHook = func(_ context.Context, call mediaCall) error {
		if call != (mediaCall{"origin", meeting, old.UserID, old.SessionID, "PA_old"}) {
			return fmt.Errorf("closed wrong transport: %+v", call)
		}
		media.mu.Lock()
		media.rooms["origin"] = mediaresource.Room{Exists: true}
		media.mu.Unlock()
		return lostResponse
	}
	replacement := f.candidate(meeting, old.UserID, "session_"+rand.Text(), "origin")
	if claimed, err := replica.Claim(f.ctx, replacement); !errors.Is(err, lostResponse) {
		if claimed != nil {
			_ = claimed.Finish(f.ctx)
		}
		t.Fatalf("replacement error=%v, want lost close acknowledgement", err)
	}
	if got := mediaSessionsCurrent(t, f, replacement); got != replacement.SessionID {
		t.Fatalf("switching fence lost: assignment=%s", got)
	}
	if _, err := store.Check(f.ctx, old); err == nil {
		t.Fatal("old token resumed after uncertain close")
	}
	outsider := f.candidate(meeting, "outsider", "session_"+rand.Text(), "origin")
	if _, err := store.Claim(f.ctx, outsider); !errors.Is(err, noCapacity) {
		t.Fatalf("uncertain close released capacity: %v", err)
	}
	if got := mediaSessionsCount(t, f, meeting); got != 512 {
		t.Fatalf("uncertain close reserved %d seats, want 512", got)
	}
	// Even an empty inspect cannot replace the lost ordered-close barrier.
	f.exec(`UPDATE meeting_media_sessions SET attempt_until=clock_timestamp()-interval '1 second',
		pending_token_until=clock_timestamp()-interval '1 second',recovery_until=NULL
		WHERE session_id=ANY($1::text[])`, []string{old.SessionID, replacement.SessionID})
	if err := replica.Reconcile(f.ctx); err != nil {
		t.Fatal(err)
	}
	if got := mediaSessionsCount(t, f, meeting); got != 512 {
		t.Fatal("empty inspect bypassed failed exact close acknowledgement")
	}
	media.closeHook = func(_ context.Context, call mediaCall) error {
		if call != (mediaCall{"origin", meeting, old.UserID, old.SessionID, "PA_old"}) {
			return fmt.Errorf("reconciliation closed wrong transport: %+v", call)
		}
		return nil
	}
	if err := replica.Reconcile(f.ctx); err != nil {
		t.Fatal(err)
	}
	if got := mediaSessionsCount(t, f, meeting); got != 511 {
		t.Fatalf("confirmed exact close did not release its seat: %d", got)
	}
	joined := mediaSessionsClaim(t, f, store, outsider, "PA_outsider")
	if err := joined.Finish(f.ctx); err != nil {
		t.Fatal(err)
	}
}

func TestMediaSessionsPostgresCrashedAttemptRequiresExpiredTokenAndAuthoritativeInspect(t *testing.T) {
	for _, settlement := range []string{"absent", "known exact transport"} {
		t.Run(settlement, func(t *testing.T) {
			f := newExpiryFixture(t)
			meeting := f.add("account", "live", time.Now(), time.Now(), 1)
			media := &testMedia{rooms: map[string]mediaresource.Room{"origin": {}}}
			store := NewSessionStore(f.runtime, media)
			request := f.candidate(meeting, "crashed_user", "session_"+rand.Text(), "origin")
			attempt, err := store.Claim(f.ctx, request)
			if err != nil {
				t.Fatal(err)
			}
			// Simulate process death: stop only the in-process lease monitor;
			// deliberately do not execute graceful Finish/Abort cleanup.
			attempt.cancel()
			<-attempt.done
			f.exec(`UPDATE meeting_media_sessions SET attempt_until=clock_timestamp()-interval '1 second' WHERE session_id=$1`, request.SessionID)
			inspections := 0
			media.inspectHook = func(context.Context, string, string) (mediaresource.Room, error) {
				inspections++
				return mediaresource.Room{}, nil
			}
			if err := store.Reconcile(f.ctx); err != nil {
				t.Fatal(err)
			}
			if got := mediaSessionsCount(t, f, meeting); got != 1 || inspections != 0 {
				t.Fatalf("unexpired JWT lost its opening fence: seats=%d inspections=%d", got, inspections)
			}
			f.exec(`UPDATE meeting_media_sessions SET pending_token_until=clock_timestamp()-interval '1 second' WHERE session_id=$1`, request.SessionID)
			media.inspectHook = nil
			media.errors = map[string]error{"origin": context.DeadlineExceeded}
			if err := store.Reconcile(f.ctx); err != nil {
				t.Fatal(err)
			}
			if got := mediaSessionsCount(t, f, meeting); got != 1 {
				t.Fatal("unavailable media resource released crashed attempt")
			}
			delete(media.errors, "origin")
			media.rooms["origin"] = mediaresource.Room{Participants: []mediaresource.Participant{{UserID: request.UserID, SessionID: request.SessionID, State: "pending"}}}
			if err := store.Reconcile(f.ctx); err != nil {
				t.Fatal(err)
			}
			if got := mediaSessionsCount(t, f, meeting); got != 1 {
				t.Fatal("unaddressable pending transport released crashed attempt")
			}
			if settlement == "absent" {
				media.rooms["origin"] = mediaresource.Room{}
			} else {
				media.rooms["origin"] = mediaresource.Room{Exists: true, Participants: []mediaresource.Participant{{UserID: request.UserID, SessionID: request.SessionID, SID: "PA_recovered", State: "joining"}}}
			}
			if err := store.Reconcile(f.ctx); err != nil {
				t.Fatal(err)
			}
			if got := mediaSessionsCount(t, f, meeting); got != 0 {
				t.Fatalf("authoritative settlement left %d crashed seats", got)
			}
			if settlement != "absent" {
				want := mediaCall{"origin", meeting, request.UserID, request.SessionID, "PA_recovered"}
				if len(media.closes) != 1 || media.closes[0] != want || len(media.rooms["origin"].Participants) != 0 {
					t.Fatalf("crashed transport not exactly retired: closes=%v room=%+v", media.closes, media.rooms["origin"])
				}
			}
			if _, err := store.Check(f.ctx, request); err == nil {
				t.Fatal("reconciled crashed token remained reusable")
			}
		})
	}
}

func TestMediaSessionsPostgresEndFencesLateOpenAndResume(t *testing.T) {
	f := newExpiryFixture(t)
	meeting := f.add("account", "live", time.Now(), time.Now(), 1)
	media := &testMedia{rooms: map[string]mediaresource.Room{"origin": {}}}
	store := NewSessionStore(f.runtime, media)
	replica := mediaSessionsReplica(t, f, media)
	request := f.candidate(meeting, "late_user", "session_"+rand.Text(), "origin")
	attempt := mediaSessionsClaim(t, f, store, request, "")
	open := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(open) }) }
	t.Cleanup(release)
	type openResult struct{ bind, finish error }
	finished := make(chan openResult, 1)
	go func() {
		select {
		case <-open:
		case <-f.ctx.Done():
			finished <- openResult{finish: f.ctx.Err()}
			return
		}
		// Upstream accepted before end but its JoinResponse arrives after the
		// terminal transaction. The exact SID still needs synchronous cleanup.
		media.mu.Lock()
		media.rooms["origin"] = mediaresource.Room{Exists: true, Participants: []mediaresource.Participant{{UserID: request.UserID, SessionID: request.SessionID, SID: "PA_late", State: "joining"}}}
		media.mu.Unlock()
		bind := attempt.Bind(f.ctx, "PA_late")
		finished <- openResult{bind: bind, finish: attempt.Finish(f.ctx)}
	}()
	tx, err := f.runtime.Begin(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err := updateMeetingState(f.ctx, tx, meeting, "ended", "", ""); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(f.ctx); err != nil {
		t.Fatal(err)
	}
	deliverLifecycle(f.ctx, f.runtime, media)
	var deliveries int
	if err := f.admin.QueryRow(f.ctx, `SELECT count(*) FROM meeting_lifecycle_deliveries WHERE meeting_id=$1 AND pending`, meeting).Scan(&deliveries); err != nil {
		t.Fatal(err)
	}
	if deliveries != 1 {
		t.Fatalf("end acknowledged while opening worker still attached: deliveries=%d", deliveries)
	}
	resume := request
	resume.Reconnect, resume.SID = true, "PA_late"
	if _, err := replica.Check(f.ctx, resume); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("ended meeting resume check=%v", err)
	}
	if _, err := replica.Claim(f.ctx, resume); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("ended meeting resume claim=%v", err)
	}
	release()
	select {
	case result := <-finished:
		if result.bind == nil || result.finish != nil {
			t.Fatalf("late upstream bind=%v finish=%v", result.bind, result.finish)
		}
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	media.mu.Lock()
	want := mediaCall{"origin", meeting, request.UserID, request.SessionID, "PA_late"}
	exactClosed := false
	for _, call := range media.closes {
		if call == want {
			exactClosed = true
		}
	}
	remaining := len(media.rooms["origin"].Participants)
	media.mu.Unlock()
	if !exactClosed || remaining != 0 {
		t.Fatalf("late exact transport survived end: closed=%v remaining=%d", exactClosed, remaining)
	}
	f.exec(`UPDATE meeting_lifecycle_deliveries SET next_attempt_at=clock_timestamp()-interval '1 second' WHERE meeting_id=$1`, meeting)
	deliverLifecycle(f.ctx, f.runtime, media)
	if err := f.admin.QueryRow(f.ctx, `SELECT count(*) FROM meeting_lifecycle_deliveries WHERE meeting_id=$1 AND pending`, meeting).Scan(&deliveries); err != nil {
		t.Fatal(err)
	}
	if deliveries != 0 {
		t.Fatal("settled late open left lifecycle delivery pending")
	}
	media.mu.Lock()
	ends := len(media.ends)
	media.mu.Unlock()
	if ends < 2 {
		t.Fatal("end was not repeated after the opening worker settled")
	}
}
