package meetings

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// permissionObject requires exact, unique, non-null keys and their JSON types.
func permissionObject(data []byte, fields map[string]any) bool {
	d := json.NewDecoder(bytes.NewReader(data))
	if token, err := d.Token(); err != nil || token != json.Delim('{') {
		return false
	}
	for d.More() {
		token, err := d.Token()
		name, ok := token.(string)
		if err != nil || !ok || fields[name] == nil {
			return false
		}
		var raw json.RawMessage
		if d.Decode(&raw) != nil || bytes.Equal(raw, []byte("null")) || json.Unmarshal(raw, fields[name]) != nil {
			return false
		}
		delete(fields, name)
	}
	token, err := d.Token()
	return err == nil && token == json.Delim('}') && len(fields) == 0 && d.Decode(new(any)) == io.EOF
}

type lifecycleDB interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

// Delivery first installs the MR's terminal fence. Even an opening worker whose
// lease expired cannot recreate a writable room after this acknowledgement.
// A second end after all workers settle also covers rooms created during end.
func deliverLifecycle(ctx context.Context, db lifecycleDB, media MediaClient) {
	work, stop := context.WithTimeout(ctx, time.Second)
	rows, err := db.Query(work, `WITH due AS (
  SELECT meeting_id,node_id FROM meeting_lifecycle_deliveries
  WHERE pending AND next_attempt_at<=statement_timestamp()
  ORDER BY next_attempt_at,meeting_id,node_id LIMIT 16 FOR UPDATE SKIP LOCKED
 ) UPDATE meeting_lifecycle_deliveries d SET next_attempt_at=statement_timestamp()+interval '5 seconds'
 FROM due WHERE d.meeting_id=due.meeting_id AND d.node_id=due.node_id RETURNING d.meeting_id,d.node_id`)
	type destination struct{ meeting, node string }
	var destinations []destination
	if err == nil {
		for rows.Next() {
			var d destination
			if err = rows.Scan(&d.meeting, &d.node); err != nil {
				break
			}
			destinations = append(destinations, d)
		}
		if err == nil {
			err = rows.Err()
		}
		rows.Close()
	}
	stop()
	if err != nil {
		return
	}
	for _, d := range destinations {
		if ctx.Err() != nil {
			return
		}
		work, stop := context.WithTimeout(ctx, 5*time.Second)
		err = media.End(work, d.node, d.meeting)
		stop()
		if err != nil {
			continue
		}
		work, stop = context.WithTimeout(ctx, time.Second)
		// No need to wait for an expired worker to acknowledge cancellation: the
		// durable local MR fence now rejects both late Join and resume. Live workers
		// must nevertheless detach before the delivery is acknowledged.
		_, err = db.Exec(work, `DELETE FROM meeting_lifecycle_deliveries d WHERE meeting_id=$1 AND node_id=$2 AND pending
   AND NOT EXISTS(SELECT 1 FROM meeting_media_sessions s WHERE s.meeting_id=d.meeting_id AND s.node_id=d.node_id
    AND s.attempt_id IS NOT NULL AND s.attempt_until>clock_timestamp())`, d.meeting, d.node)
		stop()
	}
}

// StartMediaLifecycle retries durable media end and reconciles abandoned API
// attempts. It has no broker dependency and owns no media presence state.
func StartMediaLifecycle(parent context.Context, db *pgxpool.Pool, media MediaClient, sessions *SessionStore) func() {
	ctx, cancel := context.WithCancel(parent)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			deliverLifecycle(ctx, db, media)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			work, stop := context.WithTimeout(ctx, 5*time.Second)
			_ = sessions.Reconcile(work)
			stop()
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
