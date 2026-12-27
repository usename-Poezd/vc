package meetings

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
)

// The explicitly supplied database must be disposable and migrated. All changes,
// including HTTP commits, remain inside an outer transaction that is rolled back.
type admissionPostgresDB struct{ pgx.Tx }

func (db admissionPostgresDB) BeginTx(ctx context.Context, _ pgx.TxOptions) (pgx.Tx, error) {
	return db.Tx.Begin(ctx)
}

type admissionPlacement struct {
	starts, joins int
	node          string
}

func (p *admissionPlacement) Start(context.Context, string) (string, error) {
	p.starts++
	return "origin", nil
}
func (p *admissionPlacement) Join(_ context.Context, meeting, user, join string) (Connection, error) {
	p.joins++
	return Connection{MeetingID: meeting, NodeID: p.node, Token: "test-token", AudioMode: "native"}, nil
}

type lifecycleBroker struct {
	reply    string
	err      error
	requests map[string][]byte
}

func (b *lifecycleBroker) RequestWithContext(_ context.Context, subject string, data []byte) (*nats.Msg, error) {
	if b.requests == nil {
		b.requests = map[string][]byte{}
	}
	b.requests[subject] = data
	return &nats.Msg{Data: []byte(b.reply)}, b.err
}

func TestAdmissionPostgresLifecycleAndGenerations(t *testing.T) {
	url := os.Getenv("TEST_PERMISSION_DATABASE_URL")
	if url == "" {
		t.Skip("requires explicitly supplied disposable migrated PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	id := "admission_" + rand.Text()
	if _, err = tx.Exec(ctx, `INSERT INTO meetings(meeting_id,title,owner_user_id,default_camera) VALUES ($1,'Admission test','host',true)`, id); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, `SET LOCAL ROLE api`); err != nil {
		t.Fatal(err)
	}
	placement := &admissionPlacement{node: "edge"}
	h := &handler{db: admissionPostgresDB{tx}, placement: placement}
	request := func(op operation, p Principal) *httptest.ResponseRecorder {
		t.Helper()
		h.authenticate = func(*http.Request) (Principal, error) { return p, nil }
		r := httptest.NewRequest("POST", "/", strings.NewReader(`{}`)).WithContext(ctx)
		r.SetPathValue("meeting_id", id)
		w := httptest.NewRecorder()
		h.wrap(op)(w, r)
		return w
	}
	host := Principal{UserID: "host", Organizer: true}
	for range 2 {
		if w := request(h.changeState("start"), host); w.Code != 200 {
			t.Fatalf("start=%d %s", w.Code, w.Body)
		}
	}
	if placement.starts != 1 {
		t.Fatal("repeated start reassigned Origin/recording")
	}
	roles := map[string]string{"origin": "origin", "edge": "edge", "edge2": "edge"}
	req := admissionRequest{Version: 1, MeetingID: id, UserID: "student", JoinID: "unjoined", NodeID: "edge"}
	if _, err := readAdmission(ctx, tx, roles, req); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("unjoined=%v", err)
	}
	student := Principal{UserID: "student", MeetingID: id}
	if w := request(h.join, student); w.Code != 200 {
		t.Fatalf("join=%d %s", w.Code, w.Body)
	}
	if err := tx.QueryRow(ctx, `SELECT join_id FROM meeting_participants WHERE meeting_id=$1 AND user_id='student'`, id).Scan(&req.JoinID); err != nil {
		t.Fatal(err)
	}
	first, err := readAdmission(ctx, tx, roles, req)
	if err != nil || first.Generation != 1 || first.IsHost || first.OriginID != "origin" || first.DefaultPermissions != (MediaPermissions{Camera: true}) {
		t.Fatalf("first admission=%+v %v", first, err)
	}
	old := req
	placement.node = "edge2"
	if w := request(h.join, student); w.Code != 200 {
		t.Fatalf("rejoin=%d %s", w.Code, w.Body)
	}
	if _, err := readAdmission(ctx, tx, roles, old); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal("stale admission survived manual join")
	}
	req.NodeID = "edge2"
	if err := tx.QueryRow(ctx, `SELECT join_id FROM meeting_participants WHERE meeting_id=$1 AND user_id='student'`, id).Scan(&req.JoinID); err != nil {
		t.Fatal(err)
	}
	second, err := readAdmission(ctx, tx, roles, req)
	if err != nil || second.Generation != 2 || second.IsHost {
		t.Fatalf("second admission=%+v %v", second, err)
	}
	for _, p := range []Principal{host, {UserID: "host", MeetingID: id}} {
		if w := request(h.join, p); w.Code != 200 {
			t.Fatalf("owner join=%d %s", w.Code, w.Body)
		}
		ownerReq := admissionRequest{Version: 1, MeetingID: id, UserID: "host", NodeID: "edge2"}
		if err := tx.QueryRow(ctx, `SELECT join_id FROM meeting_participants WHERE meeting_id=$1 AND user_id='host'`, id).Scan(&ownerReq.JoinID); err != nil {
			t.Fatal(err)
		}
		owner, err := readAdmission(ctx, tx, roles, ownerReq)
		if err != nil || owner.IsHost != p.Organizer {
			t.Fatalf("stored host verification=%+v %v", owner, err)
		}
	}
	// Rollback must undo both meeting end and delivery activation.
	rolled, err := tx.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := updateMeetingState(ctx, rolled, id, "ended", ""); err != nil {
		t.Fatal(err)
	}
	if err := rolled.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := readAdmission(ctx, tx, roles, req); err != nil {
		t.Fatalf("rolled back end blocked admission: %v", err)
	}
	var pending int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM meeting_lifecycle_deliveries WHERE meeting_id=$1 AND pending`, id).Scan(&pending); err != nil || pending != 0 {
		t.Fatalf("rollback left close intents %d %v", pending, err)
	}
	for range 2 {
		if w := request(h.changeState("end"), host); w.Code != 200 {
			t.Fatalf("end=%d %s", w.Code, w.Body)
		}
	}
	if _, err := readAdmission(ctx, tx, roles, req); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal("ended meeting admitted participant")
	}
	joins := placement.joins
	if w := request(h.join, student); w.Code != 409 || placement.joins != joins {
		t.Fatal("ended meeting issued new connection")
	}
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM meeting_lifecycle_deliveries WHERE meeting_id=$1 AND pending`, id).Scan(&pending); err != nil || pending != 3 {
		t.Fatalf("missing old/new node or Origin intent: %d %v", pending, err)
	}
	// A malformed ACK is retried, as is a lost reply. No other historical rows
	// are queried: delivery reads only due durable intents.
	broker := &lifecycleBroker{reply: "ok\n"}
	nodes := []string{"origin", "edge", "edge2"}
	deliverLifecycle(ctx, tx, broker, nodes)
	if len(broker.requests) != 3 {
		t.Fatalf("destinations=%v", broker.requests)
	}
	for subject, data := range broker.requests {
		var payload map[string]any
		if err := json.Unmarshal(data, &payload); err != nil || len(payload) != 3 || payload["version"] != float64(1) || payload["meeting_id"] != id || payload["state"] != "ended" {
			t.Fatalf("invalid lifecycle %s %s", subject, data)
		}
	}
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM meeting_lifecycle_deliveries WHERE meeting_id=$1`, id).Scan(&pending); err != nil || pending != 3 {
		t.Fatal("unconfirmed delivery was lost")
	}
	broker.requests = nil
	broker.err = context.DeadlineExceeded
	if _, err := tx.Exec(ctx, `UPDATE meeting_lifecycle_deliveries SET next_attempt_at=statement_timestamp() WHERE meeting_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	deliverLifecycle(ctx, tx, broker, nodes)
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM meeting_lifecycle_deliveries WHERE meeting_id=$1`, id).Scan(&pending); err != nil || pending != 3 {
		t.Fatal("lost reply removed close intent")
	}
	broker.err = nil
	broker.reply = "ok"
	broker.requests = nil
	if _, err := tx.Exec(ctx, `UPDATE meeting_lifecycle_deliveries SET next_attempt_at=statement_timestamp() WHERE meeting_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	deliverLifecycle(ctx, tx, broker, nodes)
	if len(broker.requests) != 3 {
		t.Fatal("close intents were not retried")
	}
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM meeting_lifecycle_deliveries WHERE meeting_id=$1`, id).Scan(&pending); err != nil || pending != 0 {
		t.Fatalf("acknowledged intents survived: %d %v", pending, err)
	}
	// Repeated end after successful delivery must not recreate historical work.
	if w := request(h.changeState("end"), host); w.Code != 200 {
		t.Fatal(w.Body)
	}
	broker.requests = nil
	deliverLifecycle(ctx, tx, broker, nodes)
	if len(broker.requests) != 0 {
		t.Fatal("repeated end recreated historical fanout")
	}
}
