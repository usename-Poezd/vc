package meetings

import (
	"context"
	"crypto/rand"
	"errors"
	"sync"
	"time"

	"dipl/api/internal/identifier"
	"dipl/api/internal/mediaresource"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// MediaClient operations must acknowledge actual local application and the Root
// cleanup barrier, not merely queue a close request.
type MediaClient interface {
	Inspect(context.Context, string, string) (mediaresource.Room, error)
	Close(context.Context, string, string, string, string, string) error
	End(context.Context, string, string) error
}
type SessionRequest struct {
	MeetingID, UserID, SessionID, NodeID, RootID, BridgeSession, SID string
	Reconnect                                                        bool
	TokenExpiresAt                                                   time.Time
	RootStartedAt                                                    float64
}
type Session struct {
	SessionRequest
	Identity  JoinIdentity
	ExpiresAt time.Time
	Status    string
}
type sessionDB interface {
	meetingDB
	lifecycleDB
}
type SessionStore struct {
	db    sessionDB
	media MediaClient
}

func NewSessionStore(db *pgxpool.Pool, media MediaClient) *SessionStore {
	return &SessionStore{db: db, media: media}
}

func insertCandidate(ctx context.Context, tx pgx.Tx, meeting, user, id string, c Connection, identity JoinIdentity) error {
	if _, err := tx.Exec(ctx, `UPDATE meeting_media_sessions SET status='revoked' WHERE meeting_id=$1 AND user_id=$2 AND status='candidate'`, meeting, user); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `INSERT INTO meeting_media_sessions
 (session_id,meeting_id,user_id,node_id,root_id,bridge_session,is_host,display_name,
 default_microphone,default_camera,default_screen,expires_at,root_started_at)
 VALUES($1,$2,$3,$4,COALESCE(NULLIF($5,''),(SELECT root_node_id FROM meetings WHERE meeting_id=$2)),$6,$7,$8,$9,$10,$11,$12,$13)`,
		id, meeting, user, c.NodeID, c.RootID, c.BridgeSession, identity.IsHost, identity.Name,
		identity.DefaultMicrophone, identity.DefaultCamera, identity.DefaultScreen, c.ExpiresAt, c.RootStartedAt)
	return err
}

const mediaSessionColumns = `s.meeting_id,s.user_id,s.session_id,s.node_id,s.root_id,s.bridge_session,s.sid,s.root_started_at,
 s.is_host,s.display_name,s.default_microphone,s.default_camera,s.default_screen,s.expires_at,s.status`

func scanMediaSession(row pgx.Row) (Session, error) {
	var s Session
	err := row.Scan(&s.MeetingID, &s.UserID, &s.SessionID, &s.NodeID, &s.RootID, &s.BridgeSession, &s.SID, &s.RootStartedAt,
		&s.Identity.IsHost, &s.Identity.Name, &s.Identity.DefaultMicrophone, &s.Identity.DefaultCamera, &s.Identity.DefaultScreen, &s.ExpiresAt, &s.Status)
	return s, err
}
func validSessionRequest(r SessionRequest) bool {
	return identifier.Valid(r.MeetingID) && identifier.Valid(r.UserID) && identifier.Valid(r.SessionID) && identifier.Valid(r.NodeID) && identifier.Valid(r.RootID)
}
func checkMediaSession(ctx context.Context, db rowQuerier, r SessionRequest) (Session, error) {
	if !validSessionRequest(r) {
		return Session{}, pgx.ErrNoRows
	}
	var tokenUntil *time.Time
	if !r.TokenExpiresAt.IsZero() {
		tokenUntil = &r.TokenExpiresAt
	}
	s, err := scanMediaSession(db.QueryRow(ctx, `SELECT `+mediaSessionColumns+` FROM meeting_media_sessions s JOIN meetings m USING(meeting_id)
 WHERE s.session_id=$1 AND s.meeting_id=$2 AND s.user_id=$3 AND s.node_id=$4 AND s.root_id=$5 AND s.bridge_session=$6 AND s.root_started_at=$7
 AND m.meeting_state='live' AND m.root_node_id=s.root_id
 AND ($8::timestamptz IS NULL OR $8>clock_timestamp())
 AND (m.owner_kind<>'anonymous' OR clock_timestamp()<m.started_at+interval '3 hours')
 AND ((s.status='candidate' AND s.expires_at>clock_timestamp()) OR
 (s.status='current' AND EXISTS(SELECT 1 FROM meeting_media_assignments a WHERE a.meeting_id=s.meeting_id AND a.user_id=s.user_id AND a.session_id=s.session_id)
 AND (s.attempt_until>clock_timestamp() OR s.recovery_until>clock_timestamp())))`, r.SessionID, r.MeetingID, r.UserID, r.NodeID, r.RootID, r.BridgeSession, r.RootStartedAt, tokenUntil))
	if err != nil {
		return Session{}, err
	}
	if r.Reconnect && (s.Status != "current" || r.SID == "" || s.SID != r.SID) {
		return Session{}, pgx.ErrNoRows
	}
	return s, nil
}
func (s *SessionStore) Check(ctx context.Context, r SessionRequest) (Session, error) {
	return checkMediaSession(ctx, s.db, r)
}

// Claim commits a switching fence before doing network work. The old attempt is
// canceled on every replica by its lease monitor; no SQL lock crosses the wait.
func (s *SessionStore) Claim(ctx context.Context, r SessionRequest) (*Attempt, error) {
	if !validSessionRequest(r) || r.TokenExpiresAt.IsZero() {
		return nil, pgx.ErrNoRows
	}
	tx, err := s.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	var meeting string
	if err = tx.QueryRow(ctx, `SELECT meeting_id FROM meetings WHERE meeting_id=$1 AND meeting_state='live'
 AND (owner_kind<>'anonymous' OR clock_timestamp()<started_at+interval '3 hours') FOR UPDATE`, r.MeetingID).Scan(&meeting); err != nil {
		return nil, err
	}
	candidate, err := checkMediaSession(ctx, tx, r)
	if err != nil {
		return nil, err
	}
	var current string
	err = tx.QueryRow(ctx, `SELECT session_id FROM meeting_media_assignments WHERE meeting_id=$1 AND user_id=$2`, r.MeetingID, r.UserID).Scan(&current)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if candidate.Status == "current" && current != r.SessionID {
		return nil, pgx.ErrNoRows
	}
	var busy bool
	if err = tx.QueryRow(ctx, `SELECT COALESCE(attempt_until>clock_timestamp(),false) FROM meeting_media_sessions WHERE session_id=$1`, r.SessionID).Scan(&busy); err != nil {
		return nil, err
	}
	if busy {
		return nil, invalidState
	}
	if current != "" && current != r.SessionID {
		var state string
		if err = tx.QueryRow(ctx, `SELECT status FROM meeting_media_sessions WHERE session_id=$1`, current).Scan(&state); err != nil {
			return nil, err
		}
		if state != "current" {
			return nil, invalidState
		}
	}
	if current == "" {
		var count int
		if err = tx.QueryRow(ctx, `SELECT count(*) FROM meeting_media_assignments WHERE meeting_id=$1`, r.MeetingID).Scan(&count); err != nil {
			return nil, err
		}
		if count >= 512 {
			return nil, noCapacity
		}
	}
	attemptID := rand.Text()
	previous := ""
	if current != "" && current != r.SessionID {
		previous = current
	}
	if current == r.SessionID && !r.Reconnect {
		previous = current
	}
	if previous != "" && previous != r.SessionID {
		if _, err = tx.Exec(ctx, `UPDATE meeting_media_sessions SET status='revoked' WHERE session_id=$1`, previous); err != nil {
			return nil, err
		}
	}
	if _, err = tx.Exec(ctx, `INSERT INTO meeting_media_assignments(meeting_id,user_id,session_id,previous_session_id) VALUES($1,$2,$3,NULLIF($4,''))
 ON CONFLICT(meeting_id,user_id) DO UPDATE SET session_id=EXCLUDED.session_id,previous_session_id=EXCLUDED.previous_session_id`, r.MeetingID, r.UserID, r.SessionID, previous); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE meeting_media_sessions SET status='switching',attempt_id=$2,attempt_until=clock_timestamp()+interval '10 seconds',pending_token_until=$3,recovery_until=NULL WHERE session_id=$1`, r.SessionID, attemptID, r.TokenExpiresAt); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE meetings SET entry_version=entry_version+1,join_until=clock_timestamp()+interval '1 minute' WHERE meeting_id=$1`, r.MeetingID); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	attemptCtx, cancel := context.WithCancel(ctx)
	a := &Attempt{store: s, request: r, id: attemptID, ctx: attemptCtx, cancel: cancel, done: make(chan struct{})}
	go a.monitor()
	// Same-session full reconnect must retire the old SID but preserve logical
	// media decisions. Resume reuses the exact transport and skips the close.
	if previous != "" {
		if err = s.closeSession(attemptCtx, previous, attemptID); err != nil {
			_ = a.Abort(context.WithoutCancel(ctx))
			return nil, err
		}
	}
	tx, err = s.db.BeginTx(attemptCtx, pgx.TxOptions{})
	if err != nil {
		_ = a.Abort(context.WithoutCancel(ctx))
		return nil, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if _, err = tx.Exec(attemptCtx, `SELECT meeting_id FROM meetings WHERE meeting_id=$1 FOR UPDATE`, r.MeetingID); err == nil {
		var tag interface{ RowsAffected() int64 }
		tag, err = tx.Exec(attemptCtx, `UPDATE meeting_media_sessions s SET status='current',sid=CASE WHEN $3 THEN sid ELSE '' END
  WHERE session_id=$1 AND attempt_id=$2 AND status='switching' AND attempt_until>clock_timestamp() AND pending_token_until>clock_timestamp()
  AND EXISTS(SELECT 1 FROM meetings m WHERE m.meeting_id=s.meeting_id AND m.meeting_state='live'
  AND(m.owner_kind<>'anonymous' OR clock_timestamp()<m.started_at+interval '3 hours'))`, r.SessionID, attemptID, r.Reconnect)
		if err == nil && tag.RowsAffected() != 1 {
			err = pgx.ErrNoRows
		}
	}
	if err == nil {
		_, err = tx.Exec(attemptCtx, `UPDATE meeting_media_assignments SET previous_session_id=NULL WHERE meeting_id=$1 AND user_id=$2 AND session_id=$3`, r.MeetingID, r.UserID, r.SessionID)
	}
	if err == nil {
		err = tx.Commit(attemptCtx)
	}
	if err != nil {
		_ = tx.Rollback(context.WithoutCancel(ctx))
		_ = a.Abort(context.WithoutCancel(ctx))
		return nil, err
	}
	return a, nil
}

// closeSession waits for all upstream workers to detach before inspecting. An
// expired opening lease is reconciled, never treated as proof of absence.
func (s *SessionStore) closeSession(ctx context.Context, id, ownAttempt string) error {
	for {
		var node, meeting, user, sid string
		var busy, unsettled, ended bool
		err := s.db.QueryRow(ctx, `SELECT s.node_id,s.meeting_id,s.user_id,s.sid,
  COALESCE(s.attempt_id<>$2 AND s.attempt_until>clock_timestamp(),false),
  COALESCE(s.pending_token_until>clock_timestamp() AND (s.sid='' OR s.attempt_id<>$2),false),
  m.meeting_state<>'live'
  FROM meeting_media_sessions s JOIN meetings m USING(meeting_id) WHERE s.session_id=$1`, id, ownAttempt).Scan(&node, &meeting, &user, &sid, &busy, &unsettled, &ended)
		if err != nil {
			return err
		}
		if ended {
			if err = s.media.End(ctx, node, meeting); err != nil {
				return err
			}
			// A bound terminal participant may keep listening. Only an unbound,
			// late-created upstream still needs exact transport cleanup after end.
			if sid != "" {
				return nil
			}
			busy = false
			unsettled = false
		}
		if busy {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(100 * time.Millisecond):
				continue
			}
		}
		if unsettled && ownAttempt == "" {
			return invalidState
		}
		room, err := s.media.Inspect(ctx, node, meeting)
		if err != nil {
			return err
		}
		for _, p := range room.Participants {
			if p.UserID != user || p.SessionID != id {
				continue
			}
			if p.SID == "" {
				return errors.New("media resource returned unaddressable transport")
			}
			if sid == "" {
				// A canceled opening may have reached RTC before the proxy saw its SID.
				// Persist that tuple before Close: an empty retry cannot prove that a
				// lost close response passed the ordered Root cleanup barrier.
				tag, err := s.db.Exec(ctx, `UPDATE meeting_media_sessions SET sid=$2 WHERE session_id=$1 AND (sid='' OR sid=$2)
     AND (status='revoked' OR attempt_id=$3)`, id, p.SID, ownAttempt)
				if err != nil {
					return err
				}
				if tag.RowsAffected() != 1 {
					return invalidState
				}
				sid = p.SID
			}
			if sid != p.SID {
				return invalidState
			}
		}
		if unsettled && sid == "" {
			return invalidState
		}
		// Even if inspection is empty, the SID close confirms the ordered Root
		// cleanup barrier for a previously registered transport.
		if sid != "" {
			if err = s.media.Close(ctx, node, meeting, user, id, sid); err != nil {
				return err
			}
		}
		return nil
	}
}

type Attempt struct {
	store     *SessionStore
	request   SessionRequest
	id        string
	ctx       context.Context
	cancel    context.CancelFunc
	done      chan struct{}
	once      sync.Once
	finishErr error
}

func (a *Attempt) Context() context.Context { return a.ctx }
func (a *Attempt) Check(ctx context.Context) error {
	tag, err := a.store.db.Exec(ctx, `UPDATE meeting_media_sessions s SET attempt_until=CASE
  WHEN status='current' AND sid='' THEN attempt_until ELSE clock_timestamp()+interval '10 seconds' END
 WHERE session_id=$1 AND attempt_id=$2 AND status IN('switching','current') AND attempt_until>clock_timestamp()
 AND EXISTS(SELECT 1 FROM meetings m WHERE m.meeting_id=s.meeting_id AND m.meeting_state='live'
 AND(m.owner_kind<>'anonymous' OR clock_timestamp()<m.started_at+interval '3 hours'))`, a.request.SessionID, a.id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return pgx.ErrNoRows
	}
	return nil
}
func (a *Attempt) monitor() {
	defer close(a.done)
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-a.ctx.Done():
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(a.ctx, time.Second)
			err := a.Check(ctx)
			cancel()
			if err != nil {
				a.cancel()
				return
			}
		}
	}
}
func (a *Attempt) Bind(ctx context.Context, sid string) error {
	if len(sid) < 4 || len(sid) > 128 || sid[:3] != "PA_" || !identifier.Valid(sid) {
		return invalidRequest
	}
	tag, err := a.store.db.Exec(ctx, `UPDATE meeting_media_sessions s SET sid=$3 WHERE session_id=$1 AND attempt_id=$2 AND status='current'
 AND attempt_until>clock_timestamp() AND (sid='' OR sid=$3)
 AND EXISTS(SELECT 1 FROM meetings m WHERE m.meeting_id=s.meeting_id AND m.meeting_state='live'
 AND(m.owner_kind<>'anonymous' OR clock_timestamp()<m.started_at+interval '3 hours'))`, a.request.SessionID, a.id, sid)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return pgx.ErrNoRows
	}
	return nil
}
func (a *Attempt) Finish(ctx context.Context) error { return a.finish(ctx, false) }
func (a *Attempt) Abort(ctx context.Context) error  { return a.finish(ctx, true) }
func (a *Attempt) finish(ctx context.Context, abort bool) error {
	a.once.Do(func() {
		a.cancel()
		<-a.done
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer stop()
		var sid, status string
		err := a.store.db.QueryRow(cleanup, `SELECT sid,status FROM meeting_media_sessions WHERE session_id=$1 AND attempt_id=$2`, a.request.SessionID, a.id).Scan(&sid, &status)
		if err != nil {
			a.finishErr = err
			return
		}
		closeRTC := abort || sid == "" || status != "current"
		if closeRTC {
			// Protocol failure and canceled openings are never resumable. Commit
			// revocation before contacting RTC, including when that operation times out.
			tag, err := a.store.db.Exec(cleanup, `UPDATE meeting_media_sessions SET status='revoked'
    WHERE session_id=$1 AND attempt_id=$2`, a.request.SessionID, a.id)
			if err != nil {
				a.finishErr = err
				return
			}
			if tag.RowsAffected() != 1 {
				a.finishErr = pgx.ErrNoRows
				return
			}
			var previous string
			err = a.store.db.QueryRow(cleanup, `SELECT COALESCE((SELECT previous_session_id FROM meeting_media_assignments WHERE session_id=$1),'')`, a.request.SessionID).Scan(&previous)
			if err != nil {
				a.finishErr = err
				return
			}
			if previous != "" && previous != a.request.SessionID {
				if err = a.store.closeSession(cleanup, previous, a.id); err != nil {
					a.finishErr = err
					return
				}
			}
			if err = a.store.closeSession(cleanup, a.request.SessionID, a.id); err != nil {
				a.finishErr = err
				return
			}
		}
		tx, err := a.store.db.BeginTx(cleanup, pgx.TxOptions{})
		if err != nil {
			a.finishErr = err
			return
		}
		defer tx.Rollback(cleanup)
		_, err = tx.Exec(cleanup, `UPDATE meeting_media_sessions SET attempt_id=NULL,attempt_until=NULL,
  recovery_until=CASE WHEN $3 THEN NULL ELSE clock_timestamp()+interval '60 seconds' END,
  status=CASE WHEN $3 THEN 'revoked' ELSE status END WHERE session_id=$1 AND attempt_id=$2`, a.request.SessionID, a.id, closeRTC)
		if err == nil && closeRTC {
			_, err = tx.Exec(cleanup, `DELETE FROM meeting_media_assignments WHERE session_id=$1 AND EXISTS(SELECT 1 FROM meeting_media_sessions WHERE session_id=$1 AND attempt_id IS NULL)`, a.request.SessionID)
		}
		if err == nil {
			err = tx.Commit(cleanup)
		}
		a.finishErr = err
	})
	return a.finishErr
}

// Reconcile releases stale capacity only after an authoritative local inspect
// and exact close. A dependency outage deliberately keeps the slot reserved.
func (s *SessionStore) Reconcile(ctx context.Context) error {
	rows, err := s.db.Query(ctx, `SELECT session_id FROM meeting_media_sessions WHERE status IN('switching','current','revoked')
 AND (attempt_until IS NULL OR attempt_until<=clock_timestamp())
 AND (recovery_until IS NULL OR recovery_until<=clock_timestamp()) ORDER BY reconciled_at,created_at LIMIT 32`)
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			break
		}
		ids = append(ids, id)
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return err
	}
	for _, id := range ids {
		// First revoke under the meeting lock: an in-flight recovery cannot race
		// successful inspection and recreate a transport after the capacity release.
		tx, err := s.db.BeginTx(ctx, pgx.TxOptions{})
		if err != nil {
			return err
		}
		var meeting string
		err = tx.QueryRow(ctx, `SELECT meeting_id FROM meeting_media_sessions WHERE session_id=$1`, id).Scan(&meeting)
		if err == nil {
			_, err = tx.Exec(ctx, `SELECT meeting_id FROM meetings WHERE meeting_id=$1 FOR UPDATE`, meeting)
		}
		// A bound transport whose proxy crashed has not received its recovery
		// window yet. Give it that window once, rather than treating a failed SQL
		// write during WSS teardown as proof that a live RTC participant left.
		var recovering bool
		if err == nil {
			err = tx.QueryRow(ctx, `WITH recovering AS(UPDATE meeting_media_sessions s
   SET recovery_until=clock_timestamp()+interval '60 seconds',attempt_id=NULL,attempt_until=NULL,reconciled_at=clock_timestamp()
   WHERE session_id=$1 AND status='current' AND sid<>'' AND recovery_until IS NULL
   AND attempt_until<=clock_timestamp()
   AND EXISTS(SELECT 1 FROM meetings m WHERE m.meeting_id=s.meeting_id AND m.meeting_state='live'
    AND(m.owner_kind<>'anonymous' OR clock_timestamp()<m.started_at+interval '3 hours'))
   RETURNING 1) SELECT EXISTS(SELECT 1 FROM recovering)`, id).Scan(&recovering)
		}
		var changed bool
		if err == nil && !recovering {
			err = tx.QueryRow(ctx, `WITH changed AS(UPDATE meeting_media_sessions SET status='revoked',reconciled_at=clock_timestamp()
   WHERE session_id=$1 AND (attempt_until IS NULL OR attempt_until<=clock_timestamp())
   AND(recovery_until IS NULL OR recovery_until<=clock_timestamp()) RETURNING 1) SELECT EXISTS(SELECT 1 FROM changed)`, id).Scan(&changed)
		}
		if err == nil {
			err = tx.Commit(ctx)
		} else {
			_ = tx.Rollback(ctx)
		}
		if err != nil {
			return err
		}
		if !changed {
			continue
		}
		var previous string
		err = s.db.QueryRow(ctx, `SELECT COALESCE((SELECT previous_session_id FROM meeting_media_assignments WHERE session_id=$1),'')`, id).Scan(&previous)
		if err != nil {
			return err
		}
		work, stop := context.WithTimeout(ctx, 5*time.Second)
		if previous != "" && previous != id {
			err = s.closeSession(work, previous, "")
		}
		if err == nil {
			err = s.closeSession(work, id, "")
		}
		stop()
		if err != nil {
			continue
		}
		tx, err = s.db.BeginTx(ctx, pgx.TxOptions{})
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `SELECT meeting_id FROM meetings WHERE meeting_id=$1 FOR UPDATE`, meeting)
		if err == nil {
			_, err = tx.Exec(ctx, `DELETE FROM meeting_media_assignments WHERE session_id=$1 AND EXISTS(SELECT 1 FROM meeting_media_sessions WHERE session_id=$1 AND status='revoked')`, id)
		}
		if err == nil {
			_, err = tx.Exec(ctx, `DELETE FROM meeting_media_sessions WHERE session_id=$1 AND status='revoked' AND NOT EXISTS(SELECT 1 FROM meeting_media_assignments WHERE session_id=$1 OR previous_session_id=$1)`, id)
		}
		if err == nil {
			err = tx.Commit(ctx)
		} else {
			_ = tx.Rollback(ctx)
		}
		if err != nil {
			return err
		}
	}
	_, err = s.db.Exec(ctx, `DELETE FROM meeting_media_sessions s WHERE s.session_id IN(
  SELECT session_id FROM meeting_media_sessions WHERE status='candidate' AND expires_at<=clock_timestamp() ORDER BY expires_at LIMIT 128)
  AND NOT EXISTS(SELECT 1 FROM meeting_media_assignments a WHERE a.session_id=s.session_id OR a.previous_session_id=s.session_id)`)
	return err
}
