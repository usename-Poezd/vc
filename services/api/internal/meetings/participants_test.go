package meetings

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5"
)

type participationRow struct {
	pgx.Row
	raised, approved bool
	err              error
}

func (r participationRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	*dest[0].(*bool) = r.raised
	*dest[1].(*bool) = r.approved
	return nil
}

type participationRows struct {
	pgx.Rows
	ids    []string
	next   int
	closed bool
	err    error
}

func (r *participationRows) Next() bool {
	if r.next == len(r.ids) {
		return false
	}
	r.next++
	return true
}

func (r *participationRows) Scan(dest ...any) error {
	*dest[0].(*string) = r.ids[r.next-1]
	return nil
}

func (r *participationRows) Err() error { return r.err }
func (r *participationRows) Close()     { r.closed = true }

type participationDB struct {
	self     participationRow
	pending  *participationRows
	selfArgs []any
	listArgs []any
}

func (db *participationDB) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	db.selfArgs = args
	return db.self
}

func (db *participationDB) Query(_ context.Context, _ string, args ...any) (pgx.Rows, error) {
	db.listArgs = args
	return db.pending, nil
}

func TestParticipationPrivacy(t *testing.T) {
	owner := "teacher"
	m := meeting{ID: "lecture", owner: &owner}
	for _, tc := range []struct {
		name      string
		principal Principal
		approved  bool
	}{
		{"viewer", Principal{UserID: "student", MeetingID: m.ID}, false},
		{"approved viewer", Principal{UserID: "student", MeetingID: m.ID}, true},
		{"invited organizer is not host", Principal{UserID: "other_teacher", Organizer: true, MeetingID: m.ID}, false},
		{"owner without organizer claim is not host", Principal{UserID: owner, MeetingID: m.ID}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &participationDB{self: participationRow{raised: true, approved: tc.approved}}
			result, err := readParticipation(context.Background(), db, m, tc.principal)
			if err != nil {
				t.Fatal(err)
			}
			if result.IsHost || result.Self.UserID != tc.principal.UserID || !result.Self.HandRaised || result.Self.CanPublish != tc.approved {
				t.Fatalf("wrong own state: %+v", result)
			}
			if !reflect.DeepEqual(db.selfArgs, []any{m.ID, tc.principal.UserID}) || db.listArgs != nil {
				t.Fatalf("viewer read another participant: self=%v, list=%v", db.selfArgs, db.listArgs)
			}
			encoded, err := json.Marshal(result)
			if err != nil {
				t.Fatal(err)
			}
			var response map[string]any
			if err := json.Unmarshal(encoded, &response); err != nil {
				t.Fatal(err)
			}
			if _, present := response["pending_hands"]; present {
				t.Fatalf("viewer received others' hands: %s", encoded)
			}
		})
	}
}

func TestParticipationHostHands(t *testing.T) {
	owner := "teacher"
	m := meeting{ID: "lecture", owner: &owner}
	db := &participationDB{pending: &participationRows{ids: []string{"student_a", "student_b"}}}
	result, err := readParticipation(context.Background(), db, m, Principal{UserID: owner, Organizer: true})
	if err != nil {
		t.Fatal(err)
	}
	if !result.IsHost || !result.Self.CanPublish || result.Self.UserID != owner {
		t.Fatalf("owner needs no stored approval: %+v", result)
	}
	if !reflect.DeepEqual(result.PendingHands, []pendingHand{{"student_a"}, {"student_b"}}) {
		t.Fatalf("pending hands = %+v", result.PendingHands)
	}
	if !reflect.DeepEqual(db.listArgs, []any{m.ID, owner}) || !db.pending.closed {
		t.Fatalf("wrong meeting scope or leaked rows: %+v", db)
	}
}

func TestParticipationRequiresSuccessfulJoin(t *testing.T) {
	owner := "teacher"
	for _, principal := range []Principal{
		{UserID: "student", MeetingID: "lecture"},
		{UserID: owner, Organizer: true},
	} {
		db := &participationDB{self: participationRow{err: pgx.ErrNoRows}}
		_, err := readParticipation(context.Background(), db, meeting{ID: "lecture", owner: &owner}, principal)
		if err != forbidden || db.listArgs != nil {
			t.Fatalf("unjoined user read participation: err=%v, list=%v", err, db.listArgs)
		}
	}
}

func TestParticipationDoesNotReturnPartialHands(t *testing.T) {
	owner := "teacher"
	failure := errors.New("connection interrupted")
	db := &participationDB{pending: &participationRows{ids: []string{"student"}, err: failure}}
	_, err := readParticipation(context.Background(), db, meeting{ID: "lecture", owner: &owner}, Principal{UserID: owner, Organizer: true})
	if !errors.Is(err, failure) || !db.pending.closed {
		t.Fatalf("partial read accepted or rows leaked: err=%v, closed=%v", err, db.pending.closed)
	}
}
