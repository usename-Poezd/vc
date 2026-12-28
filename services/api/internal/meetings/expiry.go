package meetings

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"dipl/api/internal/identifier"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
)

// StartMeetingExpiry runs independent deadline and confirmed-empty-room workers.
// The returned stop function waits for both workers before dependencies close.
func StartMeetingExpiry(parent context.Context, db *pgxpool.Pool, nc *nats.Conn, roles map[string]string) func() {
	ctx, cancel := context.WithCancel(parent)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		cleanup := time.NewTicker(time.Minute)
		defer cleanup.Stop()
		for {
			for ctx.Err() == nil {
				work, stop := context.WithTimeout(ctx, 5*time.Second)
				n, err := expireDeadlines(work, db, nil)
				stop()
				if err != nil || n < 32 {
					break
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			case <-cleanup.C:
				cleanExpiryRows(ctx, db)
			}
		}
	}()
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		state := make(map[string]emptyObservation)
		for {
			_ = checkEmptyMeetings(ctx, db, nc, roles, state, time.Now)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	var once sync.Once
	return func() { once.Do(func() { cancel(); wg.Wait() }) }
}

// A supplied cutoff makes boundary tests deterministic. Production takes one
// PostgreSQL statement_timestamp snapshot for each batch, never the API clock.
func expireDeadlines(ctx context.Context, db meetingDB, cutoff *time.Time) (int, error) {
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, `SELECT meeting_id, meeting_state FROM meetings
		WHERE owner_kind='anonymous' AND (
		(meeting_state='scheduled' AND created_at+interval '24 hours'<=COALESCE($1::timestamptz,statement_timestamp())) OR
		(meeting_state='live' AND started_at+interval '3 hours'<=COALESCE($1::timestamptz,statement_timestamp())))
		ORDER BY created_at, meeting_id LIMIT 32 FOR UPDATE SKIP LOCKED`, cutoff)
	if err != nil {
		return 0, err
	}
	type due struct{ id, state string }
	var batch []due
	for rows.Next() {
		var d due
		if err := rows.Scan(&d.id, &d.state); err != nil {
			rows.Close()
			return 0, err
		}
		batch = append(batch, d)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return 0, err
	}
	for _, d := range batch {
		next := "cancelled"
		if d.state == "live" {
			next = "ended"
		}
		if _, err := updateMeetingState(ctx, tx, d.id, next, ""); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(batch), nil
}

func cleanExpiryRows(ctx context.Context, db lifecycleDB) {
	for _, query := range []string{
		`DELETE FROM web_sessions WHERE session_id IN (SELECT session_id FROM web_sessions
		 WHERE expires_at<=statement_timestamp() ORDER BY expires_at LIMIT 500 FOR UPDATE SKIP LOCKED)`,
		`DELETE FROM web_limits WHERE (bucket,subject,window_start) IN (SELECT bucket,subject,window_start FROM web_limits
		 WHERE window_start<statement_timestamp()-interval '1 hour' ORDER BY window_start LIMIT 500 FOR UPDATE SKIP LOCKED)`,
	} {
		work, stop := context.WithTimeout(ctx, time.Second)
		_, _ = db.Exec(work, query)
		stop()
	}
}

type occupancy uint8

const (
	occupancyUnknown occupancy = iota
	occupancyEmpty
	occupancyOccupied
)

type emptyObservation struct {
	emptySince, lastProbe time.Time
	entryVersion          int64
}

// observeEmpty requires a fresh, complete confirmation on every decision.
func observeEmpty(previous emptyObservation, version int64, result occupancy, now time.Time) (emptyObservation, bool) {
	if result != occupancyEmpty {
		return emptyObservation{}, false
	}
	if previous.emptySince.IsZero() || previous.entryVersion != version || now.Before(previous.lastProbe) || now.Sub(previous.lastProbe) > 10*time.Second {
		previous = emptyObservation{emptySince: now, entryVersion: version}
	}
	previous.lastProbe = now
	return previous, now.Sub(previous.emptySince) >= 180*time.Second
}

type occupancyMeeting struct {
	id, origin string
	version    int64
	nodes      []string
}

func probeOccupancy(ctx context.Context, nc lifecycleRequester, roles map[string]string, m occupancyMeeting) occupancy {
	if nc == nil || !identifier.Valid(m.origin) || roles[m.origin] != "origin" {
		return occupancyUnknown
	}
	data, _ := json.Marshal(struct {
		Version   int    `json:"version"`
		MeetingID string `json:"meeting_id"`
	}{1, m.id})
	seen := make(map[string]struct{}, len(m.nodes)+1)
	for i := -1; i < len(m.nodes); i++ {
		node := m.origin
		if i >= 0 {
			node = m.nodes[i]
		}
		if _, ok := seen[node]; ok {
			continue
		}
		seen[node] = struct{}{}
		if !identifier.Valid(node) || (roles[node] != "origin" && roles[node] != "edge") {
			return occupancyUnknown
		}
		work, stop := context.WithTimeout(ctx, time.Second)
		reply, err := nc.RequestWithContext(work, "roomctl."+node+".occupancy", data)
		stop()
		if err != nil || reply == nil {
			return occupancyUnknown
		}
		switch string(reply.Data) {
		case "occupied":
			return occupancyOccupied
		case "empty":
		default:
			return occupancyUnknown
		}
	}
	return occupancyEmpty
}

func checkEmptyMeetings(ctx context.Context, db meetingDB, nc lifecycleRequester, roles map[string]string, state map[string]emptyObservation, clock func() time.Time) error {
	work, stop := context.WithTimeout(ctx, time.Second)
	rows, err := db.Query(work, `SELECT m.meeting_id,m.entry_version,COALESCE(m.recording_node_id,''),
		ARRAY(SELECT d.node_id FROM meeting_lifecycle_deliveries d WHERE d.meeting_id=m.meeting_id AND NOT d.pending ORDER BY d.node_id)
		FROM meetings m WHERE m.meeting_state='live' AND m.entry_version>0 ORDER BY m.meeting_id`)
	var meetings []occupancyMeeting
	if err == nil {
		for rows.Next() {
			var m occupancyMeeting
			if err = rows.Scan(&m.id, &m.version, &m.origin, &m.nodes); err != nil {
				break
			}
			meetings = append(meetings, m)
		}
		if err == nil {
			err = rows.Err()
		}
		rows.Close()
	}
	stop()
	if err != nil {
		clear(state)
		return err
	}
	// Each worker has at most one outstanding Core NATS request. All SQL rows
	// have closed before starting this bounded pool; no connection waits on SFU.
	type probe struct {
		result occupancy
		at     time.Time
	}
	results := make([]probe, len(meetings))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range min(8, len(meetings)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				started := clock()
				result := probeOccupancy(ctx, nc, roles, meetings[i])
				at := clock()
				if at.Sub(started) > 10*time.Second {
					result = occupancyUnknown
				}
				results[i] = probe{result, at}
			}
		}()
	}
	for i := range meetings {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	seen := make(map[string]struct{}, len(meetings))
	for i, m := range meetings {
		seen[m.id] = struct{}{}
		result := results[i]
		if clock().Sub(result.at) > 10*time.Second {
			result.result = occupancyUnknown
		}
		next, ready := observeEmpty(state[m.id], m.version, result.result, result.at)
		if next.emptySince.IsZero() {
			delete(state, m.id)
			continue
		}
		state[m.id] = next
		if ready {
			work, stop := context.WithTimeout(ctx, time.Second)
			reset, err := endEmptyMeeting(work, db, m)
			stop()
			if reset || err != nil {
				delete(state, m.id)
			}
		}
	}
	for id := range state {
		if _, ok := seen[id]; !ok {
			delete(state, id)
		}
	}
	return nil
}

// reset=false only when a still-valid join lease postpones this decision.
func endEmptyMeeting(ctx context.Context, db meetingDB, m occupancyMeeting) (reset bool, err error) {
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return true, err
	}
	defer tx.Rollback(ctx)
	var state string
	var version int64
	if err = tx.QueryRow(ctx, `SELECT meeting_state,entry_version FROM meetings WHERE meeting_id=$1 FOR UPDATE`, m.id).Scan(&state, &version); err != nil {
		return true, err
	}
	if state != "live" || version != m.version {
		return true, nil
	}
	var joining bool
	if err = tx.QueryRow(ctx, `SELECT COALESCE(join_until>clock_timestamp(),false) FROM meetings WHERE meeting_id=$1`, m.id).Scan(&joining); err != nil {
		return true, err
	}
	if joining {
		return false, nil
	}
	if _, err = updateMeetingState(ctx, tx, m.id, "ended", ""); err != nil {
		return true, err
	}
	return true, tx.Commit(ctx)
}
