package meetings

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"os"
	"testing"
	"time"

	"dipl/api/internal/recording"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
)

func TestAdmissionPostgresCore(t *testing.T) {
	databaseURL, natsURL := os.Getenv("TEST_PERMISSION_DATABASE_URL"), os.Getenv("TEST_PERMISSION_NATS_URL")
	if databaseURL == "" || natsURL == "" {
		t.Skip("requires explicitly supplied disposable PostgreSQL and Core NATS")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	id := "admission_bus_" + rand.Text()
	if _, err := admin.Exec(ctx, `INSERT INTO meetings(meeting_id,title,owner_user_id,meeting_state,default_screen,recording_id,recording_node_id,started_at) VALUES ($1,'Admission bus test','host','live',true,$2::uuid,'origin',statement_timestamp())`, id, recording.NewID()); err != nil {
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
	stop, err := StartRoomControl(context.Background(), runtime, api, map[string]string{"origin": "origin", "edge": "edge"})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	req := admissionRequest{Version: 1, NodeID: "edge", MeetingID: id, UserID: "student", JoinID: "join"}
	request := func() []byte {
		t.Helper()
		data, _ := json.Marshal(req)
		reply, err := sfu.RequestWithContext(ctx, "roomctl.api.admit.edge", data)
		if err != nil {
			t.Fatal(err)
		}
		return reply.Data
	}
	if data := request(); string(data) != "denied" {
		t.Fatalf("unjoined received %s", data)
	}
	tx, err := runtime.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := insertParticipant(ctx, tx, id, "student", "edge", "join", false, ""); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var snapshot admission
	if err := json.Unmarshal(request(), &snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.Generation != 1 || snapshot.JoinID != "join" || snapshot.IsHost || snapshot.OriginID != "origin" || snapshot.DefaultPermissions != (MediaPermissions{Screen: true}) {
		t.Fatalf("Core admission=%+v", snapshot)
	}
	outsider, err := nats.Connect(natsURL, nats.NoReconnect())
	if err != nil {
		t.Fatal(err)
	}
	defer outsider.Close()
	data, _ := json.Marshal(req)
	if _, err := outsider.Request("roomctl.api.admit.edge", data, 50*time.Millisecond); err != nats.ErrTimeout {
		t.Fatalf("foreign inbox replied: %v", err)
	}
	if _, err := sfu.Request("roomctl.api.admit.unknown", data, 50*time.Millisecond); err != nats.ErrNoResponders {
		t.Fatalf("unconfigured node subscribed: %v", err)
	}
	for _, bad := range []string{`{"version":1,"version":1}`, `{"version":1,"meeting_id":"m","user_id":"student","join_id":"join","node_id":"origin"}`} {
		reply, err := sfu.Request("roomctl.api.admit.edge", []byte(bad), time.Second)
		if err != nil || string(reply.Data) != "denied" {
			t.Fatalf("malformed request not denied: %v %v", reply, err)
		}
	}
	req.JoinID = "old"
	if data := request(); string(data) != "denied" {
		t.Fatalf("stale join received %s", data)
	}
	req.JoinID = "join"
	// Dependency failure is a timeout, never a false admission or revocation.
	runtime.Close()
	data, _ = json.Marshal(req)
	if _, err := sfu.Request("roomctl.api.admit.edge", data, 50*time.Millisecond); err != nats.ErrTimeout {
		t.Fatalf("database failure became reply: %v", err)
	}
	stop()
	if err := api.FlushWithContext(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := sfu.Request("roomctl.api.admit.edge", data, 50*time.Millisecond); err != nats.ErrNoResponders {
		t.Fatalf("subscription survived stop: %v", err)
	}
}
