package meetings

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func ownershipRequest(h *handler, op operation, body string, p Principal) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", "/v1/meetings/meeting", strings.NewReader(body))
	r.SetPathValue("meeting_id", "meeting")
	w := httptest.NewRecorder()
	if err := op(w, r, p); err != nil {
		writeError(w, err)
	}
	return w
}

func TestOwnershipCreationScope(t *testing.T) {
	for _, kind := range []string{"", "account", "anonymous", "unknown"} {
		for _, organizer := range []bool{false, true} {
			for _, scope := range []string{"", "meeting"} {
				p := Principal{UserID: "owner", SessionKind: kind, Organizer: organizer, MeetingID: scope}
				want := scope == "" && ((kind == "" && organizer) || (kind == "account" && !organizer))
				if p.canCreate() != want {
					t.Errorf("creation scope kind=%q organizer=%v meeting=%q", kind, organizer, scope)
				}
				if !want {
					// No database: every non-creator must be refused before persistence.
					h := &handler{}
					if w := ownershipRequest(h, h.create, `{"title":"Meeting"}`, p); w.Code != 403 {
						t.Errorf("creation status=%d for %+v", w.Code, p)
					}
				}
			}
		}
	}
}

func TestOwnershipKindsAndInvitations(t *testing.T) {
	owner := "owner"
	for _, kind := range []string{"", "account", "anonymous"} {
		m := meeting{ID: "meeting", owner: &owner, ownerKind: kind}
		for _, tc := range []struct {
			name           string
			p              Principal
			host, readable bool
		}{
			{"CLI", Principal{UserID: owner, Organizer: true}, kind == "", kind == ""},
			{"account", Principal{UserID: owner, SessionKind: "account", DisplayName: "Анна"}, kind == "account", kind == "account"},
			{"anonymous", Principal{UserID: owner, SessionKind: "anonymous", MeetingID: m.ID, DisplayName: "Анна"}, kind == "anonymous", kind == "anonymous"},
			{"other CLI", Principal{UserID: "other", Organizer: true}, false, false},
			{"other account", Principal{UserID: "other", SessionKind: "account"}, false, false},
			{"other anonymous", Principal{UserID: "other", SessionKind: "anonymous", MeetingID: m.ID}, false, false},
			{"anonymous different meeting", Principal{UserID: owner, SessionKind: "anonymous", MeetingID: "other"}, false, false},
			{"anonymous without scope", Principal{UserID: owner, SessionKind: "anonymous"}, false, false},
			{"cookie invitation", Principal{UserID: owner, SessionKind: "account", MeetingID: m.ID}, false, false},
			{"cookie organizer", Principal{UserID: owner, SessionKind: "account", Organizer: true}, false, false},
			{"anonymous organizer", Principal{UserID: owner, SessionKind: "anonymous", MeetingID: m.ID, Organizer: true}, false, false},
			{"JWT same identity", Principal{UserID: owner, MeetingID: m.ID, DisplayName: "Анна"}, false, true},
			{"personal invitation", Principal{UserID: "other", MeetingID: m.ID}, false, true},
			{"organizer invitation", Principal{UserID: owner, MeetingID: m.ID, Organizer: true}, false, true},
			{"unscoped JWT", Principal{UserID: owner}, false, false},
			{"other invitation", Principal{UserID: owner, MeetingID: "other"}, false, false},
			{"unknown cookie", Principal{UserID: owner, SessionKind: "unknown", MeetingID: m.ID}, false, false},
		} {
			t.Run(kind+"/"+tc.name, func(t *testing.T) {
				if m.host(tc.p) != tc.host || m.readable(tc.p) != tc.readable {
					t.Fatalf("host=%v readable=%v, want %v/%v", m.host(tc.p), m.readable(tc.p), tc.host, tc.readable)
				}
			})
		}
	}
	for _, owner := range []*string{nil, new(string)} {
		m := meeting{ID: "meeting", owner: owner}
		for _, p := range []Principal{{Organizer: true}, {UserID: "owner", MeetingID: m.ID}, {SessionKind: "anonymous", MeetingID: m.ID}} {
			if m.host(p) || m.readable(p) {
				t.Fatal("ownerless meeting granted access")
			}
		}
	}
}

func TestParseCreationOwnershipForms(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		anonymous  bool
		wantName   string
		want       MediaPermissions
		valid      bool
	}{
		{"account", `{"title":"Meeting"}`, false, "", MediaPermissions{}, true},
		{"anonymous", `{"title":"Meeting","display_name":" Анна "}`, true, "Анна", MediaPermissions{}, true},
		{"anonymous permissions", `{"title":"Meeting","display_name":"Анна","default_permissions":{"microphone":true,"camera":false,"screen":true}}`, true, "Анна", MediaPermissions{Microphone: true, Screen: true}, true},
		{"account name forbidden", `{"title":"Meeting","display_name":"Анна"}`, false, "", MediaPermissions{}, false},
		{"anonymous name required", `{"title":"Meeting"}`, true, "", MediaPermissions{}, false},
		{"anonymous blank name", `{"title":"Meeting","display_name":"  "}`, true, "", MediaPermissions{}, false},
		{"anonymous name control", `{"title":"Meeting","display_name":"a\nb"}`, true, "", MediaPermissions{}, false},
		{"duplicate name", `{"title":"Meeting","display_name":"Анна","display_name":"Ева"}`, true, "", MediaPermissions{}, false},
		{"null name", `{"title":"Meeting","display_name":null}`, true, "", MediaPermissions{}, false},
		{"role injection", `{"title":"Meeting","display_name":"Анна","organizer":true}`, true, "", MediaPermissions{}, false},
		{"owner injection", `{"title":"Meeting","owner_kind":"anonymous"}`, false, "", MediaPermissions{}, false},
		{"null defaults", `{"title":"Meeting","display_name":"Анна","default_permissions":null}`, true, "", MediaPermissions{}, false},
		{"partial defaults", `{"title":"Meeting","display_name":"Анна","default_permissions":{"microphone":true}}`, true, "", MediaPermissions{}, false},
		{"null source", `{"title":"Meeting","display_name":"Анна","default_permissions":{"microphone":null,"camera":false,"screen":false}}`, true, "", MediaPermissions{}, false},
		{"duplicate source", `{"title":"Meeting","display_name":"Анна","default_permissions":{"microphone":true,"camera":false,"screen":false,"screen":true}}`, true, "", MediaPermissions{}, false},
		{"empty title", `{"title":"","display_name":"Анна"}`, true, "", MediaPermissions{}, false},
		{"nul title", `{"title":"a\u0000b","display_name":"Анна"}`, true, "", MediaPermissions{}, false},
		{"long title", `{"title":"` + strings.Repeat("я", 257) + `","display_name":"Анна"}`, true, "", MediaPermissions{}, false},
		{"invalid UTF8", "{\"title\":\"\xff\"}", false, "", MediaPermissions{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			title, name, defaults, err := parseCreation(json.RawMessage(tc.body), tc.anonymous)
			if (err == nil) != tc.valid {
				t.Fatalf("err=%v, valid=%v", err, tc.valid)
			}
			if tc.valid && (title != "Meeting" || name != tc.wantName || defaults != tc.want) {
				t.Fatalf("parsed %q %q %+v", title, name, defaults)
			}
		})
	}
}

type ownershipCreationDB struct {
	*workflowDB
	limitErr error
	creates  int
}

func (db *ownershipCreationDB) QueryRow(ctx context.Context, query string, args ...any) pgx.Row {
	if strings.Contains(query, "web_limits") {
		return workflowRow{values: []any{1}, err: db.limitErr}
	}
	db.creates++
	return db.workflowDB.QueryRow(ctx, query, args...)
}

func TestAccountCreationPreservesOwnershipAndEnforcesQuota(t *testing.T) {
	for _, tc := range []struct {
		name     string
		limitErr error
		status   int
	}{
		{"allowed", nil, 201},
		{"quota exhausted", pgx.ErrNoRows, 429},
		{"quota unavailable", errors.New("private database failure"), 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, tx, placement := workflowHandler("")
			db := &ownershipCreationDB{workflowDB: h.db.(*workflowDB), limitErr: tc.limitErr}
			h.db = db
			p := Principal{UserID: "acct_owner", SessionKind: "account", DisplayName: "Анна"}
			w := ownershipRequest(h, h.create, `{"title":"Meeting"}`, p)
			if w.Code != tc.status {
				t.Fatalf("status=%d body=%s", w.Code, w.Body)
			}
			if tc.status == 201 {
				if db.creates != 1 || tx.meeting.ownerKind != "account" || !tx.meeting.host(p) {
					t.Fatal("created meeting lost account ownership")
				}
				if w.Header().Get("Location") != "/v1/meetings/"+tx.meeting.ID {
					t.Fatal("creation returned incorrect Location")
				}
			} else if db.creates != 0 || strings.Contains(w.Body.String(), "private") {
				t.Fatal("failed quota allowed insertion or exposed private details")
			}
			if placement.startCalls != 0 || placement.joinCalls != 0 || len(tx.nodes) != 0 {
				t.Fatal("creation allocated media resources")
			}
		})
	}
}

func TestOwnershipRecordingKeyPrivacy(t *testing.T) {
	owner, key := "owner", "recordings/meeting/manifest.json"
	for _, tc := range []struct {
		name, kind string
		p          Principal
		visible    bool
	}{
		{"CLI", "", Principal{UserID: owner, Organizer: true, DisplayName: "Анна"}, true},
		{"account", "account", Principal{UserID: owner, SessionKind: "account", DisplayName: "Анна"}, true},
		{"anonymous", "anonymous", Principal{UserID: owner, SessionKind: "anonymous", MeetingID: "meeting", DisplayName: "Анна"}, true},
		{"personal invitation", "account", Principal{UserID: "guest", MeetingID: "meeting"}, true},
		{"named JWT guest", "account", Principal{UserID: owner, MeetingID: "meeting", DisplayName: "Анна"}, false},
	} {
		for _, list := range []bool{false, true} {
			suffix := "/get"
			if list {
				suffix = "/list"
			}
			t.Run(tc.name+suffix, func(t *testing.T) {
				h := &handler{db: &guestDB{m: meeting{ID: "meeting", owner: &owner, ownerKind: tc.kind, ManifestKey: &key, MediaKey: &key}}}
				op := h.get
				if list {
					op = h.list
				}
				w := ownershipRequest(h, op, `{}`, tc.p)
				if w.Code != 200 {
					t.Fatalf("status=%d %s", w.Code, w.Body)
				}
				var m meeting
				if list {
					var page struct {
						Items []meeting `json:"items"`
					}
					if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil {
						t.Fatal(err)
					}
					if len(page.Items) != 1 {
						t.Fatalf("items=%d", len(page.Items))
					}
					m = page.Items[0]
				} else if err := json.Unmarshal(w.Body.Bytes(), &m); err != nil {
					t.Fatal(err)
				}
				if (m.ManifestKey != nil) != tc.visible || (m.MediaKey != nil) != tc.visible {
					t.Fatal("recording privacy confused owner and named guest")
				}
				for _, field := range []string{"owner_user_id", "owner_kind", "expired", "entry_version", "join_until"} {
					if strings.Contains(w.Body.String(), `"`+field+`"`) {
						t.Fatalf("exposed internal field %s", field)
					}
				}
			})
		}
	}
}

func TestOwnershipJoinPersistsVerifiedRoleAndName(t *testing.T) {
	for _, kind := range []string{"", "account", "anonymous"} {
		for _, guest := range []bool{false, true} {
			h, tx, _ := workflowHandler("live")
			tx.meeting.ownerKind = kind
			p := Principal{UserID: "host", SessionKind: kind, DisplayName: "Анна"}
			if kind == "" {
				p.Organizer = true
			}
			if kind == "anonymous" {
				p.MeetingID = "meeting"
			}
			if guest {
				p = Principal{UserID: "host", MeetingID: "meeting", DisplayName: "Анна"}
			}
			w := ownershipRequest(h, h.join, `{}`, p)
			if w.Code != 200 || tx.hosts[p.UserID] == guest || tx.names[p.UserID] != "Анна" || !tx.joinUntil {
				t.Fatalf("kind=%q guest=%v: status=%d host=%v name=%q", kind, guest, w.Code, tx.hosts[p.UserID], tx.names[p.UserID])
			}
		}
	}
}

func TestOwnershipStateChangesRequireHost(t *testing.T) {
	for _, kind := range []string{"", "account", "anonymous"} {
		for _, action := range []string{"start", "end", "cancel"} {
			state := "scheduled"
			if action == "end" {
				state = "live"
			}
			for _, guest := range []bool{false, true} {
				h, tx, placement := workflowHandler(state)
				tx.meeting.ownerKind = kind
				p := Principal{UserID: "host", SessionKind: kind}
				if kind == "" {
					p.Organizer = true
				}
				if kind == "anonymous" {
					p.MeetingID = "meeting"
				}
				if guest {
					p = Principal{UserID: "host", MeetingID: "meeting", DisplayName: "Анна"}
				}
				w := ownershipRequest(h, h.changeState(action), `{}`, p)
				want := 200
				if guest {
					want = 403
				}
				if w.Code != want {
					t.Fatalf("kind=%q action=%s guest=%v: %d %s", kind, action, guest, w.Code, w.Body)
				}
				if guest && (tx.commits != 0 || placement.startCalls != 0) {
					t.Fatal("guest changed state or allocated media")
				}
			}
		}
	}
	h, tx, placement := workflowHandler("scheduled")
	tx.meeting.ownerKind = "account"
	w := ownershipRequest(h, h.changeState("start"), `{}`, Principal{UserID: "host", Organizer: true})
	if w.Code != 404 || placement.startCalls != 0 || tx.commits != 0 {
		t.Fatal("CLI claimed matching account identity")
	}
}

func TestExpiredMeetingBlocksNewAccess(t *testing.T) {
	for _, state := range []string{"scheduled", "live"} {
		h, tx, placement := workflowHandler(state)
		tx.meeting.ownerKind, tx.meeting.expired = "anonymous", true
		public := &handler{db: &guestDB{m: tx.meeting}, issue: func(Principal) (string, error) { t.Fatal("expired meeting issued guest JWT"); return "", nil }}
		if w := guestRequest(public, "meeting", `{"display_name":"Анна"}`); w.Code != 409 {
			t.Fatalf("guest state=%s status=%d", state, w.Code)
		}
		if w := ownershipRequest(h, h.join, `{}`, Principal{UserID: "guest", MeetingID: "meeting"}); w.Code != 409 {
			t.Fatalf("join state=%s status=%d", state, w.Code)
		}
		if placement.joinCalls != 0 || tx.commits != 0 || len(tx.nodes) != 0 {
			t.Fatal("expired meeting admitted participant")
		}
	}
}

func TestAnonymousDeadlineStateTransitions(t *testing.T) {
	for _, tc := range []struct {
		state, action string
		status        int
	}{
		{"scheduled", "start", 409},
		{"scheduled", "cancel", 200},
		{"live", "end", 200},
		{"live", "start", 200},
		{"ended", "end", 200},
		{"cancelled", "cancel", 200},
	} {
		h, tx, placement := workflowHandler(tc.state)
		tx.meeting.ownerKind, tx.meeting.expired = "anonymous", true
		p := Principal{UserID: "host", SessionKind: "anonymous", MeetingID: "meeting"}
		w := ownershipRequest(h, h.changeState(tc.action), `{}`, p)
		if w.Code != tc.status || placement.startCalls != 0 {
			t.Fatalf("%s/%s status=%d calls=%d", tc.state, tc.action, w.Code, placement.startCalls)
		}
	}
}

func TestDeadlineCrossingDuringPlacementRejectsConnectionAndStart(t *testing.T) {
	h, tx, placement := workflowHandler("live")
	tx.meeting.ownerKind = "anonymous"
	tx.noJoinRow = true
	w := ownershipRequest(h, h.join, `{}`, Principal{UserID: "guest", MeetingID: "meeting"})
	if w.Code != 409 || placement.joinCalls != 1 || len(tx.nodes) != 0 || tx.commits != 0 || strings.Contains(w.Body.String(), "token") {
		t.Fatal("expired post-placement join returned admission")
	}
	h, tx, placement = workflowHandler("scheduled")
	tx.meeting.ownerKind = "anonymous"
	tx.stateErr = pgx.ErrNoRows
	w = ownershipRequest(h, h.changeState("start"), `{}`, Principal{UserID: "host", SessionKind: "anonymous", MeetingID: "meeting"})
	if w.Code != 409 || placement.startCalls != 1 || tx.commits != 0 {
		t.Fatal("expired post-placement start changed meeting state")
	}
}
