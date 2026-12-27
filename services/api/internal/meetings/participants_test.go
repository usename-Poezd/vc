package meetings

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

type participationRows struct {
	pgx.Rows
	values [][]any
	next   int
	closed bool
	err    error
}

func (r *participationRows) Next() bool {
	if r.next == len(r.values) {
		return false
	}
	r.next++
	return true
}
func (r *participationRows) Scan(dest ...any) error {
	return (workflowRow{values: r.values[r.next-1]}).Scan(dest...)
}
func (r *participationRows) Err() error { return r.err }
func (r *participationRows) Close()     { r.closed = true }

type participationDB struct {
	self                pgx.Row
	hands, participants *participationRows
	selfArgs            []any
	listArgs            [][]any
}

func (db *participationDB) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	db.selfArgs = args
	return db.self
}
func (db *participationDB) Query(_ context.Context, _ string, args ...any) (pgx.Rows, error) {
	db.listArgs = append(db.listArgs, args)
	if len(db.listArgs) == 1 {
		return db.hands, nil
	}
	return db.participants, nil
}

func TestPermissionParticipationPrivacy(t *testing.T) {
	owner := "teacher"
	m := meeting{ID: "meeting", owner: &owner}
	for _, p := range []Principal{{UserID: "student", MeetingID: m.ID}, {UserID: "other_teacher", Organizer: true, MeetingID: m.ID}, {UserID: owner, MeetingID: m.ID}} {
		db := &participationDB{self: workflowRow{values: []any{true}}, hands: &participationRows{values: [][]any{{"student"}, {"teacher"}}}}
		result, err := readParticipation(context.Background(), db, m, p)
		if err != nil || result.IsHost || !result.Self.HandRaised || result.Participants != nil || !reflect.DeepEqual(result.RaisedHands, []raisedHand{{"student"}, {"teacher"}}) {
			t.Fatalf("privacy or hands: %+v %v", result, err)
		}
		if len(db.listArgs) != 1 || !reflect.DeepEqual(db.listArgs[0], []any{m.ID}) || !db.hands.closed {
			t.Fatal("guest queried private participant data")
		}
		data, _ := json.Marshal(result)
		if strings.Contains(string(data), "permissions") || strings.Contains(string(data), "participant_sid") || strings.Contains(string(data), "can_publish") {
			t.Fatalf("private data leaked: %s", data)
		}
	}
}
func TestPermissionParticipationOwner(t *testing.T) {
	owner := "teacher"
	db := &participationDB{self: workflowRow{values: []any{true}}, hands: &participationRows{values: [][]any{{owner}}}, participants: &participationRows{values: [][]any{{"silent_edge", "PA_abc", true, false, true, true}}}}
	result, err := readParticipation(context.Background(), db, meeting{ID: "meeting", owner: &owner}, Principal{UserID: owner, Organizer: true})
	if err != nil || !result.IsHost || result.Participants == nil || !reflect.DeepEqual(*result.Participants, []managedParticipant{{UserID: "silent_edge", ParticipantSID: "PA_abc", Permissions: MediaPermissions{Microphone: true, Screen: true}, Pending: true}}) {
		t.Fatalf("owner result=%+v err=%v", result, err)
	}
	if !db.hands.closed || !db.participants.closed {
		t.Fatal("rows leaked")
	}
	data, _ := json.Marshal(result)
	if strings.Contains(string(data), "join_id") || strings.Contains(string(data), "node_id") || strings.Contains(string(data), "token") {
		t.Fatalf("transport data exposed: %s", data)
	}
}
func TestPermissionParticipationRequiresJoinAndCompleteLists(t *testing.T) {
	owner := "teacher"
	m := meeting{ID: "meeting", owner: &owner}
	p := Principal{UserID: owner, Organizer: true}
	db := &participationDB{self: workflowRow{err: pgx.ErrNoRows}}
	if _, err := readParticipation(context.Background(), db, m, p); err != forbidden || len(db.listArgs) != 0 {
		t.Fatal("unjoined owner read participation")
	}
	failure := errors.New("connection interrupted")
	for _, failHands := range []bool{false, true} {
		db = &participationDB{self: workflowRow{values: []any{false}}, hands: &participationRows{values: [][]any{{"student"}}}, participants: &participationRows{}}
		if failHands {
			db.hands.err = failure
		} else {
			db.participants.err = failure
		}
		result, err := readParticipation(context.Background(), db, m, p)
		if !errors.Is(err, failure) || result.RaisedHands != nil || result.Participants != nil {
			t.Fatalf("partial list returned: %+v %v", result, err)
		}
	}
	db = &participationDB{self: workflowRow{values: []any{false}}, hands: &participationRows{}, participants: &participationRows{}}
	result, err := readParticipation(context.Background(), db, m, p)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(result)
	if !strings.Contains(string(data), `"raised_hands":[]`) || !strings.Contains(string(data), `"participants":[]`) {
		t.Fatalf("empty lists not arrays: %s", data)
	}
}
