package meetings

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"time"

	"dipl/api/internal/identifier"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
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

type admissionRequest struct {
	Version   int    `json:"version"`
	MeetingID string `json:"meeting_id"`
	UserID    string `json:"user_id"`
	JoinID    string `json:"join_id"`
	NodeID    string `json:"node_id"`
}

type admission struct {
	admissionRequest
	OriginID           string           `json:"origin_id"`
	Generation         int64            `json:"generation"`
	IsHost             bool             `json:"is_host"`
	DefaultPermissions MediaPermissions `json:"default_permissions"`
	DisplayName        string           `json:"display_name,omitempty"`
}

func parseAdmission(data []byte, node string) (admissionRequest, bool) {
	var req admissionRequest
	ok := len(data) <= 4096 && permissionObject(data, map[string]any{
		"version": &req.Version, "meeting_id": &req.MeetingID, "user_id": &req.UserID,
		"join_id": &req.JoinID, "node_id": &req.NodeID,
	}) && req.Version == 1 && req.NodeID == node && identifier.Valid(node) &&
		identifier.Valid(req.MeetingID) && identifier.Valid(req.UserID) && identifier.Valid(req.JoinID)
	return req, ok
}

func readAdmission(ctx context.Context, db rowQuerier, roles map[string]string, req admissionRequest) (admission, error) {
	result := admission{admissionRequest: req}
	if role := roles[req.NodeID]; role != "origin" && role != "edge" {
		return admission{}, pgx.ErrNoRows
	}
	err := db.QueryRow(ctx, `SELECT m.recording_node_id, p.generation, p.is_host,
		m.default_microphone, m.default_camera, m.default_screen, COALESCE(p.display_name,'')
		FROM meeting_participants AS p JOIN meetings AS m USING (meeting_id)
		WHERE m.meeting_state = 'live' AND p.meeting_id = $1 AND p.user_id = $2
		AND p.join_id = $3 AND p.last_joined_node_id = $4 AND m.recording_node_id IS NOT NULL`,
		req.MeetingID, req.UserID, req.JoinID, req.NodeID).
		Scan(&result.OriginID, &result.Generation, &result.IsHost,
			&result.DefaultPermissions.Microphone, &result.DefaultPermissions.Camera, &result.DefaultPermissions.Screen, &result.DisplayName)
	if err != nil {
		return admission{}, err
	}
	if roles[result.OriginID] != "origin" || !identifier.Valid(result.OriginID) || result.Generation < 1 {
		return admission{}, pgx.ErrNoRows
	}
	return result, nil
}

// confirmAdmission serializes SFU confirmation with joins and meeting closure.
// Failed or stale admissions roll back the entry version as well as the lock.
func confirmAdmission(ctx context.Context, db meetingDB, roles map[string]string, req admissionRequest) (admission, error) {
	if role := roles[req.NodeID]; role != "origin" && role != "edge" {
		return admission{}, pgx.ErrNoRows
	}
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return admission{}, err
	}
	defer tx.Rollback(ctx)
	var id string
	// Acquire the lock before checking the clock: waiting for another operation
	// must not allow an admission whose deadline passed during that wait.
	err = tx.QueryRow(ctx, `SELECT meeting_id FROM meetings
		WHERE meeting_id=$1 AND meeting_state='live' FOR UPDATE`, req.MeetingID).Scan(&id)
	if err != nil {
		return admission{}, err
	}
	tag, err := tx.Exec(ctx, `UPDATE meetings SET entry_version=entry_version+1
		WHERE meeting_id=$1 AND meeting_state='live'
		AND (owner_kind<>'anonymous' OR clock_timestamp()<started_at+interval '3 hours')`, req.MeetingID)
	if err != nil {
		return admission{}, err
	}
	if tag.RowsAffected() == 0 {
		return admission{}, pgx.ErrNoRows
	}
	result, err := readAdmission(ctx, tx, roles, req)
	if err != nil {
		return admission{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return admission{}, err
	}
	return result, nil
}

type lifecycleDB interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

type lifecycleRequester interface {
	RequestWithContext(context.Context, string, []byte) (*nats.Msg, error)
}

// deliverLifecycle claims only due intents. A crashed worker or lost reply leaves
// the durable intent due again; SFU closure is idempotent. SQL is never held while
// waiting for a node, and concurrent API processes can safely share the queue.
func deliverLifecycle(ctx context.Context, db lifecycleDB, nc lifecycleRequester, nodes []string) {
	queryCtx, cancel := context.WithTimeout(ctx, time.Second)
	rows, err := db.Query(queryCtx, `WITH due AS (
		SELECT meeting_id, node_id FROM meeting_lifecycle_deliveries
		WHERE pending AND next_attempt_at <= statement_timestamp() AND node_id = ANY($1::text[])
		ORDER BY next_attempt_at, meeting_id, node_id LIMIT 16 FOR UPDATE SKIP LOCKED
	) UPDATE meeting_lifecycle_deliveries AS d
		SET next_attempt_at = statement_timestamp() + interval '30 seconds'
		FROM due WHERE d.meeting_id = due.meeting_id AND d.node_id = due.node_id
		RETURNING d.meeting_id, d.node_id`, nodes)
	if err != nil {
		cancel()
		return
	}
	type destination struct{ meeting, node string }
	var destinations []destination
	for rows.Next() {
		var d destination
		if err := rows.Scan(&d.meeting, &d.node); err != nil {
			rows.Close()
			cancel()
			return
		}
		destinations = append(destinations, d)
	}
	err = rows.Err()
	rows.Close()
	cancel()
	if err != nil {
		return
	}
	for _, d := range destinations {
		if ctx.Err() != nil {
			return
		}
		data, _ := json.Marshal(struct {
			Version   int    `json:"version"`
			MeetingID string `json:"meeting_id"`
			State     string `json:"state"`
		}{1, d.meeting, "ended"})
		requestCtx, stop := context.WithTimeout(ctx, time.Second)
		reply, err := nc.RequestWithContext(requestCtx, "roomctl."+d.node+".lifecycle", data)
		stop()
		if err != nil || reply == nil || string(reply.Data) != "ok" {
			continue
		}
		deleteCtx, stop := context.WithTimeout(ctx, time.Second)
		_, _ = db.Exec(deleteCtx, `DELETE FROM meeting_lifecycle_deliveries
			WHERE meeting_id = $1 AND node_id = $2 AND pending`, d.meeting, d.node)
		stop()
	}
}

// StartRoomControl serves trusted SFU admissions and retries durable end delivery.
// Publication rights and participant presence are deliberately never stored here.
func StartRoomControl(parent context.Context, db *pgxpool.Pool, nc *nats.Conn, roles map[string]string) (func(), error) {
	var nodes []string
	for node, role := range roles {
		if !identifier.Valid(node) || (role != "origin" && role != "edge") {
			return nil, errors.New("invalid room control node")
		}
		nodes = append(nodes, node)
	}
	ctx, cancel := context.WithCancel(parent)
	var subs []*nats.Subscription
	var wg sync.WaitGroup
	var once sync.Once
	close := func() {
		once.Do(func() {
			cancel()
			for _, sub := range subs {
				_ = sub.Unsubscribe()
			}
			wg.Wait()
		})
	}
	messages := make(chan *nats.Msg, 128)
	for _, node := range nodes {
		sub, err := nc.QueueSubscribe("roomctl.api.admit."+node, "meeting-admission", func(msg *nats.Msg) {
			select {
			case messages <- msg:
			case <-ctx.Done():
			default:
			}
		})
		if err != nil {
			close()
			return nil, err
		}
		subs = append(subs, sub)
	}
	wg.Add(2)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-messages:
				node := strings.TrimPrefix(msg.Subject, "roomctl.api.admit.")
				prefix := "_INBOX.permissions." + node + "."
				if roles[node] == "" || !strings.HasPrefix(msg.Reply, prefix) || len(msg.Reply) <= len(prefix) {
					continue
				}
				req, ok := parseAdmission(msg.Data, node)
				if !ok {
					_ = msg.Respond([]byte("denied"))
					continue
				}
				queryCtx, stop := context.WithTimeout(ctx, time.Second)
				result, err := confirmAdmission(queryCtx, db, roles, req)
				stop()
				if errors.Is(err, pgx.ErrNoRows) {
					_ = msg.Respond([]byte("denied"))
					continue
				}
				// Dependency failures never become an admission or a revocation.
				if err != nil || ctx.Err() != nil {
					continue
				}
				data, err := json.Marshal(result)
				if err == nil {
					_ = msg.Respond(data)
				}
			}
		}
	}()
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			deliverLifecycle(ctx, db, nc, nodes)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	flushCtx, stop := context.WithTimeout(ctx, time.Second)
	err := nc.FlushWithContext(flushCtx)
	stop()
	if err != nil {
		close()
		return nil, err
	}
	return close, nil
}
