package meetings

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type workflowRow struct {
	values []any
	err    error
}

func (r workflowRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) != len(r.values) {
		return errors.New("unexpected row shape")
	}
	for i, value := range r.values {
		reflect.ValueOf(dest[i]).Elem().Set(reflect.ValueOf(value))
	}
	return nil
}

func workflowMeetingRow(m meeting) pgx.Row {
	return workflowRow{values: []any{m.ID, m.Title, m.Scenario, m.Mode, m.CreatedAt, m.StartedAt,
		m.EndedAt, m.DurationMS, m.States.Meeting, m.States.Recording, m.States.Transcription,
		m.States.Analysis, m.ManifestKey, m.MediaKey, m.owner}}
}

type workflowTx struct {
	pgx.Tx
	meeting     meeting
	nodes       map[string]*string
	approved    bool
	writeErr    error
	commits     int
	joinedUsers []string
	readUsers   []string
}

func (tx *workflowTx) QueryRow(_ context.Context, query string, args ...any) pgx.Row {
	if strings.Contains(query, "FROM meetings") {
		return workflowMeetingRow(tx.meeting)
	}
	user := args[1].(string)
	tx.readUsers = append(tx.readUsers, user)
	if strings.Contains(query, "SELECT EXISTS") {
		return workflowRow{values: []any{tx.approved}}
	}
	if node, ok := tx.nodes[user]; ok {
		return workflowRow{values: []any{node}}
	}
	return workflowRow{err: pgx.ErrNoRows}
}

func (tx *workflowTx) Exec(_ context.Context, _ string, args ...any) (pgconn.CommandTag, error) {
	if tx.writeErr != nil {
		return pgconn.CommandTag{}, tx.writeErr
	}
	user, node := args[1].(string), args[2].(string)
	tx.nodes[user] = &node
	tx.joinedUsers = append(tx.joinedUsers, user)
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}
func (tx *workflowTx) Commit(context.Context) error   { tx.commits++; return nil }
func (tx *workflowTx) Rollback(context.Context) error { return nil }

type workflowDB struct {
	meetingDB
	tx *workflowTx
}

func (db *workflowDB) BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error) { return db.tx, nil }
func (db *workflowDB) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	owner := args[4].(string)
	m := meeting{ID: args[0].(string), Title: args[1].(string), Scenario: args[2].(string),
		Mode: args[3].(string), owner: &owner, States: states{Meeting: "scheduled"}}
	db.tx.meeting = m
	return workflowMeetingRow(m)
}

type workflowPlacement struct {
	Placement
	joinNode   string
	joinErr    error
	audioErr   error
	joinCalls  int
	audioCalls int
	audioArgs  []string
}

func (p *workflowPlacement) Join(_ context.Context, meetingID, _ string, speaker bool, _ string) (Connection, error) {
	p.joinCalls++
	return Connection{MeetingID: meetingID, NodeID: p.joinNode, CanPublish: speaker, AudioMode: "native"}, p.joinErr
}
func (p *workflowPlacement) Audio(_ context.Context, node, meetingID, user, sid string) (AudioPermission, error) {
	p.audioCalls++
	p.audioArgs = []string{node, meetingID, user, sid}
	if p.audioErr != nil {
		return AudioPermission{}, p.audioErr
	}
	return AudioPermission{AudioMode: "native", ExpiresAt: "2030-01-01T00:00:15Z"}, nil
}

func workflowHandler(mode, state string) (*handler, *workflowTx, *workflowPlacement) {
	owner := "host"
	tx := &workflowTx{meeting: meeting{ID: "meeting", Mode: mode, owner: &owner, States: states{Meeting: state}},
		nodes: map[string]*string{}}
	placement := &workflowPlacement{joinNode: "edge"}
	return &handler{db: &workflowDB{tx: tx}, placement: placement}, tx, placement
}

func workflowRequest(h *handler, op operation, body string, principal Principal) *httptest.ResponseRecorder {
	h.authenticate = func(*http.Request) (Principal, error) { return principal, nil }
	r := httptest.NewRequest("POST", "/v1/meetings/meeting", strings.NewReader(body))
	r.SetPathValue("meeting_id", "meeting")
	w := httptest.NewRecorder()
	h.wrap(op)(w, r)
	return w
}

func TestCreateModesAreIndependentOfScenarioAndLegacyDefaults(t *testing.T) {
	for _, scenario := range []string{"lecture", "hr_interview"} {
		for _, mode := range []string{"", "conference", "webinar"} {
			t.Run(scenario+"/"+mode, func(t *testing.T) {
				h, tx, _ := workflowHandler("", "")
				body := `{"title":"Meeting","scenario":"` + scenario + `"`
				if mode != "" {
					body += `,"mode":"` + mode + `"`
				}
				w := workflowRequest(h, h.create, body+`}`, Principal{UserID: "host", Organizer: true})
				wantMode := mode
				if wantMode == "" {
					wantMode = "webinar"
				}
				var result meeting
				if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
					t.Fatal(err)
				}
				if w.Code != 201 || result.Mode != wantMode || tx.meeting.Mode != wantMode || result.Scenario != scenario {
					t.Fatal("creation lost mode, inferred it from scenario, or changed the legacy default")
				}
			})
		}
	}
}

func TestSpeakerAuthorizationPreservesWebinarModeration(t *testing.T) {
	for _, tc := range []struct {
		name, mode string
		principal  Principal
		approved   bool
		want       int
	}{
		{"conference guest", "conference", Principal{UserID: "guest", MeetingID: "meeting"}, false, 200},
		{"conference outsider", "conference", Principal{UserID: "guest", MeetingID: "other"}, false, 404},
		{"webinar guest", "webinar", Principal{UserID: "guest", MeetingID: "meeting"}, false, 403},
		{"webinar approved", "webinar", Principal{UserID: "guest", MeetingID: "meeting"}, true, 200},
		{"webinar host", "webinar", Principal{UserID: "host", Organizer: true}, false, 200},
		{"invited organizer", "webinar", Principal{UserID: "other-host", Organizer: true, MeetingID: "meeting"}, false, 403},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, tx, placement := workflowHandler(tc.mode, "live")
			tx.approved = tc.approved
			w := workflowRequest(h, h.join, `{"role":"speaker"}`, tc.principal)
			if w.Code != tc.want {
				t.Fatalf("status=%d, want=%d", w.Code, tc.want)
			}
			if tc.want == 200 {
				if placement.joinCalls != 1 || tx.nodes[tc.principal.UserID] == nil || *tx.nodes[tc.principal.UserID] != "edge" || tx.commits != 1 {
					t.Fatal("successful join failed to persist the user's assigned node")
				}
			} else if placement.joinCalls != 0 || tx.commits != 0 || len(tx.nodes) != 0 {
				t.Fatal("unauthorized speaker was placed or persisted")
			}
		})
	}
}

func TestAudioRequiresLiveAccessibleMeetingAndOwnLastJoin(t *testing.T) {
	for _, mode := range []string{"conference", "webinar"} {
		for _, tc := range []struct {
			name, state, scope string
			joined, unknownNode bool
			node               string
			brokerErr          error
			want               int
		}{
			{"current node", "live", "meeting", true, false, "edge", nil, 200},
			{"different node", "live", "meeting", true, false, "origin", nil, 403},
			{"no own join", "live", "meeting", false, false, "edge", nil, 403},
			{"unknown assigned node", "live", "meeting", true, true, "edge", nil, 403},
			{"scheduled", "scheduled", "meeting", true, false, "edge", nil, 409},
			{"ended", "ended", "meeting", true, false, "edge", nil, 409},
			{"revoked access", "live", "other", true, false, "edge", nil, 404},
			{"NATS unavailable", "live", "meeting", true, false, "edge", errors.New("private broker error"), 503},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				h, tx, placement := workflowHandler(mode, tc.state)
				edge := "edge"
				tx.nodes["other-user"] = &edge
				if tc.joined {
					tx.nodes["guest"] = &edge
					if tc.unknownNode {
						tx.nodes["guest"] = nil
					}
				}
				placement.audioErr = tc.brokerErr
				w := workflowRequest(h, h.audio, `{"node_id":"`+tc.node+`","participant_sid":"PA_Current123"}`, Principal{UserID: "guest", MeetingID: tc.scope})
				if w.Code != tc.want || w.Header().Get("Cache-Control") != "no-store" {
					t.Fatalf("status=%d, want=%d, Cache-Control=%q", w.Code, tc.want, w.Header().Get("Cache-Control"))
				}
				if tc.want == 200 {
					var result map[string]string
					if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
						t.Fatal(err)
					}
					if !reflect.DeepEqual(result, map[string]string{"audio_mode": "native", "expires_at": "2030-01-01T00:00:15Z"}) ||
						!reflect.DeepEqual(placement.audioArgs, []string{"edge", "meeting", "guest", "PA_Current123"}) {
						t.Fatal("response or command was not private to the calling user")
					}
				} else if strings.Contains(w.Body.String(), "capability") || strings.Contains(w.Body.String(), "private broker") {
					t.Fatal("failure response leaked a capability or private dependency error")
				}
				if tc.want != 200 && tc.want != 503 && placement.audioCalls != 0 {
					t.Fatal("unauthorized or inactive user published an audio command")
				}
				for _, user := range tx.readUsers {
					if user != "guest" {
						t.Fatal("audio authorization read another user's assignment")
					}
				}
			})
		}
	}
}

func TestFailedJoinPersistenceDoesNotReturnConnection(t *testing.T) {
	h, tx, _ := workflowHandler("conference", "live")
	tx.writeErr = errors.New("private database failure")
	w := workflowRequest(h, h.join, `{"role":"speaker"}`, Principal{UserID: "guest", MeetingID: "meeting"})
	if w.Code != 503 || tx.commits != 0 || tx.nodes["guest"] != nil || strings.Contains(w.Body.String(), "token") {
		t.Fatal("join returned credentials without persisting its audio assignment")
	}
}

func TestSuccessfulRejoinInvalidatesOldAudioNodeButFailedJoinDoesNot(t *testing.T) {
	h, tx, placement := workflowHandler("conference", "live")
	principal := Principal{UserID: "guest", MeetingID: "meeting"}
	origin := "origin"
	tx.nodes["guest"] = &origin
	placement.joinErr = errors.New("route unavailable")
	if w := workflowRequest(h, h.join, `{"role":"speaker"}`, principal); w.Code != 503 {
		t.Fatalf("failed join status=%d", w.Code)
	}
	if *tx.nodes["guest"] != "origin" {
		t.Fatal("failed placement replaced the last successful join node")
	}
	if w := workflowRequest(h, h.audio, `{"node_id":"origin","participant_sid":"PA_Current123"}`, principal); w.Code != 200 {
		t.Fatalf("old connection lost audio after failed join: %d", w.Code)
	}
	placement.joinErr = nil
	if w := workflowRequest(h, h.join, `{"role":"speaker"}`, principal); w.Code != 200 {
		t.Fatalf("successful rejoin status=%d", w.Code)
	}
	if w := workflowRequest(h, h.audio, `{"node_id":"origin","participant_sid":"PA_Current123"}`, principal); w.Code != 403 {
		t.Fatalf("old node still authorized after successful rejoin: %d", w.Code)
	}
	if w := workflowRequest(h, h.audio, `{"node_id":"edge","participant_sid":"PA_Current123"}`, principal); w.Code != 200 {
		t.Fatalf("new node lacks audio: %d", w.Code)
	}
}

func TestConferenceParticipationAllowsSpeakerWithoutReadingOthers(t *testing.T) {
	for _, host := range []bool{false, true} {
		owner := "host"
		p := Principal{UserID: "guest", MeetingID: "meeting"}
		if host {
			p = Principal{UserID: owner, Organizer: true}
		}
		db := &participationDB{self: participationRow{}}
		m := meeting{ID: "meeting", Mode: "conference", owner: &owner}
		result, err := readParticipation(context.Background(), db, m, p)
		if err != nil || !result.Self.CanPublish || result.IsHost != host || db.listArgs != nil {
			t.Fatal("conference participant requires approval or reads other participants")
		}
	}
}
