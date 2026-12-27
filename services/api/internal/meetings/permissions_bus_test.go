package meetings

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
)

func TestPermissionPostgresCoreSync(t *testing.T) {
	databaseURL, natsURL := os.Getenv("TEST_PERMISSION_DATABASE_URL"), os.Getenv("TEST_PERMISSION_NATS_URL")
	if databaseURL == "" || natsURL == "" {
		t.Skip("requires explicitly supplied disposable PostgreSQL and Core NATS")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal("invalid disposable PostgreSQL configuration")
	}
	defer admin.Close()
	id := "permission_bus_" + rand.Text()
	if _, err := admin.Exec(ctx, `INSERT INTO meetings(meeting_id,title,owner_user_id,meeting_state,default_screen) VALUES ($1,'Permission bus test','host','live',true)`, id); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := admin.Exec(context.Background(), `DELETE FROM meetings WHERE meeting_id=$1`, id); err != nil {
			t.Error(err)
		}
	}()
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.RuntimeParams["role"] = "api"
	runtime, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	api, err := nats.Connect(natsURL, nats.NoReconnect())
	if err != nil {
		t.Fatal(err)
	}
	defer api.Close()
	sfu, err := nats.Connect(natsURL, nats.NoReconnect(), nats.CustomInboxPrefix("_INBOX.permissions.edge"))
	if err != nil {
		t.Fatal(err)
	}
	defer sfu.Close()
	// Background has no deadline: service startup must provide its own bounded flush.
	stop, err := StartPermissionSync(context.Background(), runtime, api, map[string]string{"edge": "edge"})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	req := map[string]any{"version": 1, "node_id": "edge", "meeting_id": id, "user_id": "student", "join_id": "join", "participant_sid": "PA_abc", "issued_at": time.Now().UTC().Format(time.RFC3339Nano), "applied_revision": 0}
	request := func() []byte {
		t.Helper()
		req["issued_at"] = time.Now().UTC().Format(time.RFC3339Nano)
		data, _ := json.Marshal(req)
		reply, err := sfu.RequestWithContext(ctx, "permissions.edge.sync", data)
		if err != nil {
			t.Fatal(err)
		}
		return reply.Data
	}
	if data := request(); string(data) != "denied" {
		t.Fatalf("unjoined participant received %s", data)
	}
	tx, err := runtime.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := insertParticipant(ctx, tx, id, "student", "edge", "join", false); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var snapshot PermissionSnapshot
	if err := json.Unmarshal(request(), &snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.Revision != 1 || snapshot.JoinID != "join" || snapshot.Permissions != (MediaPermissions{Screen: true}) || snapshot.ExpiresAt.Sub(snapshot.IssuedAt) != 15*time.Second {
		t.Fatalf("incorrect Core snapshot: %+v", snapshot)
	}
	req["applied_revision"] = 1
	if err := json.Unmarshal(request(), &snapshot); err != nil {
		t.Fatal(err)
	}
	var applied int64
	if err := admin.QueryRow(ctx, `SELECT applied_revision FROM meeting_participants WHERE meeting_id=$1 AND user_id='student'`, id).Scan(&applied); err != nil || applied != 1 {
		t.Fatalf("Core acknowledgment=%d err=%v", applied, err)
	}
	outsider, err := nats.Connect(natsURL, nats.NoReconnect())
	if err != nil {
		t.Fatal(err)
	}
	defer outsider.Close()
	req["issued_at"] = time.Now().UTC().Format(time.RFC3339Nano)
	data, _ := json.Marshal(req)
	if _, err := outsider.Request("permissions.edge.sync", data, 50*time.Millisecond); err != nats.ErrTimeout {
		t.Fatalf("foreign inbox replied: %v", err)
	}
	if _, err := sfu.Request("permissions.edge.sync", []byte(`{"version":1,"version":1}`), 50*time.Millisecond); err != nats.ErrTimeout {
		t.Fatalf("malformed request replied: %v", err)
	}
	req["join_id"] = "old"
	if data := request(); string(data) != "denied" {
		t.Fatalf("old join response: %s", data)
	}
	req["join_id"] = "join"
	// A dependency failure must time out, not falsely revoke the participant.
	runtime.Close()
	req["issued_at"] = time.Now().UTC().Format(time.RFC3339Nano)
	data, _ = json.Marshal(req)
	if _, err := sfu.Request("permissions.edge.sync", data, 50*time.Millisecond); err != nats.ErrTimeout {
		t.Fatalf("database failure became reply: %v", err)
	}
	stop()
	if _, err := sfu.Request("permissions.edge.sync", data, 50*time.Millisecond); err != nats.ErrNoResponders {
		t.Fatalf("subscription survived stop: %v", err)
	}
}
