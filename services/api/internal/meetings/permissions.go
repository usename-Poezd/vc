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
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
)

// PermissionSnapshot binds a short-lived publication lease to one confirmed SFU session.
type PermissionSnapshot struct {
	Version        int              `json:"version"`
	NodeID         string           `json:"node_id"`
	MeetingID      string           `json:"meeting_id"`
	UserID         string           `json:"user_id"`
	JoinID         string           `json:"join_id"`
	ParticipantSID string           `json:"participant_sid"`
	IssuedAt       time.Time        `json:"issued_at"`
	Revision       int64            `json:"revision"`
	Permissions    MediaPermissions `json:"permissions"`
	ExpiresAt      time.Time        `json:"expires_at"`
}

type permissionSync struct {
	PermissionSnapshot
	AppliedRevision int64
}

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

func parsePermissionSync(data []byte, node string, now time.Time) (permissionSync, bool) {
	var req permissionSync
	var issued string
	if len(data) > 4096 || !permissionObject(data, map[string]any{
		"version": &req.Version, "node_id": &req.NodeID, "meeting_id": &req.MeetingID,
		"user_id": &req.UserID, "join_id": &req.JoinID, "participant_sid": &req.ParticipantSID,
		"issued_at": &issued, "applied_revision": &req.AppliedRevision,
	}) || req.Version != 1 || req.NodeID != node || !identifier.Valid(node) ||
		!identifier.Valid(req.MeetingID) || !identifier.Valid(req.UserID) || !identifier.Valid(req.JoinID) ||
		!ValidParticipantSID(req.ParticipantSID) || req.AppliedRevision < 0 || !strings.HasSuffix(issued, "Z") {
		return req, false
	}
	var err error
	req.IssuedAt, err = time.Parse(time.RFC3339Nano, issued)
	return req, err == nil && req.IssuedAt.Format(time.RFC3339Nano) == issued &&
		!req.IssuedAt.After(now) && now.Sub(req.IssuedAt) < time.Second
}

func syncPermission(ctx context.Context, db rowQuerier, req permissionSync, now time.Time) (PermissionSnapshot, error) {
	snapshot := req.PermissionSnapshot
	err := db.QueryRow(ctx, `UPDATE meeting_participants AS p SET
 participant_sid = $5, last_seen_at = $6,
 applied_revision = CASE WHEN p.participant_sid = $5 THEN GREATEST(p.applied_revision, $7) ELSE 0 END
 FROM meetings AS m WHERE m.meeting_id = p.meeting_id AND m.meeting_state = 'live'
 AND p.meeting_id = $1 AND p.user_id = $2 AND p.last_joined_node_id = $3 AND p.join_id = $4
 AND (p.last_seen_at IS NULL OR p.last_seen_at <= $6) AND $7 <= p.permission_revision
 RETURNING p.permission_revision, COALESCE(p.microphone, m.default_microphone),
 COALESCE(p.camera, m.default_camera), COALESCE(p.screen, m.default_screen)`,
		req.MeetingID, req.UserID, req.NodeID, req.JoinID, req.ParticipantSID, req.IssuedAt, req.AppliedRevision).
		Scan(&snapshot.Revision, &snapshot.Permissions.Microphone, &snapshot.Permissions.Camera, &snapshot.Permissions.Screen)
	snapshot.IssuedAt = now.UTC()
	snapshot.ExpiresAt = snapshot.IssuedAt.Add(15 * time.Second)
	return snapshot, err
}

// StartPermissionSync confirms presence from trusted SFUs, independently of REST credentials.
func StartPermissionSync(parent context.Context, db *pgxpool.Pool, nc *nats.Conn, roles map[string]string) (func(), error) {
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
	for node, role := range roles {
		if !identifier.Valid(node) || (role != "origin" && role != "edge") {
			close()
			return nil, errors.New("invalid permission node")
		}
		sub, err := nc.QueueSubscribe("permissions."+node+".sync", "meeting-permissions", func(msg *nats.Msg) {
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
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-messages:
				parts := strings.Split(msg.Subject, ".")
				if len(parts) != 3 || parts[0] != "permissions" || parts[2] != "sync" {
					continue
				}
				node := parts[1]
				if _, ok := roles[node]; !ok || !strings.HasPrefix(msg.Reply, "_INBOX.permissions."+node+".") || len(msg.Reply) <= len("_INBOX.permissions."+node+".") {
					continue
				}
				req, ok := parsePermissionSync(msg.Data, node, time.Now())
				if !ok {
					continue
				}
				queryCtx, stop := context.WithTimeout(ctx, time.Second)
				snapshot, err := syncPermission(queryCtx, db, req, time.Now())
				stop()
				if errors.Is(err, pgx.ErrNoRows) {
					_ = msg.Respond([]byte("denied"))
					continue
				}
				if err != nil || ctx.Err() != nil {
					continue
				}
				data, err := json.Marshal(snapshot)
				if err == nil {
					_ = msg.Respond(data)
				}
			}
		}
	}()
	flushCtx, stopFlush := context.WithTimeout(ctx, time.Second)
	err := nc.FlushWithContext(flushCtx)
	stopFlush()
	if err != nil {
		close()
		return nil, err
	}
	return close, nil
}
