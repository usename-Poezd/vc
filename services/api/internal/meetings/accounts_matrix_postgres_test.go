package meetings

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
)

func accountsPostgresPrivate(t *testing.T, response accountsPostgresResponse, recording bool) {
	t.Helper()
	for _, key := range []string{"owner_kind", "owner_user_id", "entry_version", "join_until", "expired", "password_hash", "password_salt", "secret_hash", "email"} {
		if strings.Contains(string(response.body), `"`+key+`"`) {
			t.Fatalf("public response exposes %s", key)
		}
	}
	if !recording && strings.Contains(string(response.body), "recordings/") {
		t.Fatal("browser response exposes recording object keys")
	}
}

func (h *accountsPostgres) admission(client *http.Client, s *httptest.Server, credential, id, user, name string, host bool) {
	h.t.Helper()
	accountsPostgresStatus(h.t, h.request(client, s, "POST", "/v1/meetings/"+id+"/join", `{}`, credential), 200)
	var joinID, storedName string
	var storedHost bool
	if err := h.runtime.QueryRow(h.ctx, `SELECT join_id,COALESCE(display_name,''),is_host FROM meeting_participants WHERE meeting_id=$1 AND user_id=$2`, id, user).Scan(&joinID, &storedName, &storedHost); err != nil {
		h.t.Fatal("reading committed participation:", err)
	}
	if storedName != name || storedHost != host {
		h.t.Fatal("join persisted the wrong name or host role")
	}
	a, err := checkMediaSession(h.ctx, h.runtime, SessionRequest{MeetingID: id, UserID: user, NodeID: "edge", RootID: "origin", RootStartedAt: 1, BridgeSession: "command:instance", SessionID: joinID})
	if err != nil || a.Identity.IsHost != host || a.Identity.Name != name {
		h.t.Fatal("real admission disagrees with the committed browser role")
	}
}

func TestAccountsPostgresOwnershipMatrixAndAdmission(t *testing.T) {
	h := newAccountsPostgres(t, true)
	accountBrowser := accountsPostgresClient(t, h.first)
	account := h.register(accountBrowser, h.email(), "Анна")
	otherBrowser := accountsPostgresClient(t, h.second)
	other := h.register(otherBrowser, h.email(), "Борис")
	accountMeeting := h.meeting(accountBrowser, h.first, account.SessionID)
	secondMeeting := h.meeting(accountBrowser, h.second, account.SessionID)
	otherMeeting := h.meeting(otherBrowser, h.first, other.SessionID)
	cli := h.token(Principal{UserID: account.Sub, Organizer: true})
	cliMeeting := h.meeting(accountBrowser, h.first, cli)
	ownerBrowser := accountsPostgresClient(t, h.first)
	selector := h.prepare(ownerBrowser)
	response := h.anonymous(ownerBrowser, selector, h.title())
	accountsPostgresStatus(t, response, 201)
	owner := accountsPostgresProfile(t, response, "anonymous")
	ownerCLI := h.token(Principal{UserID: owner.Sub, Organizer: true})
	guest := h.token(Principal{UserID: account.Sub, DisplayName: account.DisplayName, MeetingID: accountMeeting.ID})
	personal := h.token(Principal{UserID: "personal_" + strings.TrimPrefix(account.Sub, "acct_"), MeetingID: accountMeeting.ID})
	anonymousGuest := h.token(Principal{UserID: owner.Sub, DisplayName: owner.DisplayName, MeetingID: owner.MeetingID})
	ownerless := "ownerless_" + strings.TrimPrefix(account.Sub, "acct_")
	h.ids = append(h.ids, ownerless)
	if _, err := h.admin.Exec(h.ctx, `INSERT INTO meetings(meeting_id,title) VALUES ($1,'Unowned integration fixture')`, ownerless); err != nil {
		t.Fatal(err)
	}
	ownerlessPass := h.token(Principal{UserID: account.Sub, MeetingID: ownerless})

	type actor struct {
		name       string
		client     *http.Client
		credential string
		visible    []string
	}
	actors := []actor{
		{"account", accountBrowser, account.SessionID, []string{accountMeeting.ID, secondMeeting.ID}},
		{"other-account", otherBrowser, other.SessionID, []string{otherMeeting.ID}},
		{"cli-same-sub", accountBrowser, cli, []string{cliMeeting.ID}},
		{"anonymous", ownerBrowser, owner.SessionID, []string{owner.MeetingID}},
		{"cli-anonymous-sub", ownerBrowser, ownerCLI, nil},
		{"guest-same-id-name", accountBrowser, guest, []string{accountMeeting.ID}},
		{"personal-invitation", accountBrowser, personal, []string{accountMeeting.ID}},
		{"guest-with-owner-cookie", ownerBrowser, anonymousGuest, []string{owner.MeetingID}},
		{"ownerless-invitation", accountBrowser, ownerlessPass, nil},
	}
	all := []string{accountMeeting.ID, secondMeeting.ID, otherMeeting.ID, cliMeeting.ID, owner.MeetingID, ownerless}
	for _, a := range actors {
		func() {
			visible := make(map[string]bool)
			for _, id := range a.visible {
				visible[id] = true
			}
			// limit=1 forces the keyset branch, including a final empty cursor.
			seen := make(map[string]bool)
			path := "/v1/meetings?limit=1"
			for page := 0; ; page++ {
				if page > len(a.visible) {
					t.Fatal("pagination did not terminate")
				}
				result := h.request(a.client, h.second, "GET", path, "", a.credential)
				accountsPostgresStatus(t, result, 200)
				accountsPostgresPrivate(t, result, a.credential == cli || a.credential == personal)
				var body struct {
					Items      []meeting `json:"items"`
					NextCursor *string   `json:"next_cursor"`
				}
				if json.Unmarshal(result.body, &body) != nil || len(body.Items) > 1 {
					t.Fatal("invalid paginated list")
				}
				for _, m := range body.Items {
					if !visible[m.ID] || seen[m.ID] {
						t.Fatal("list leaked a foreign type, repeated a row, or returned an ownerless meeting")
					}
					seen[m.ID] = true
				}
				if body.NextCursor == nil {
					break
				}
				path = "/v1/meetings?limit=1&cursor=" + url.QueryEscape(*body.NextCursor)
			}
			if len(seen) != len(visible) {
				t.Fatal("list omitted an authorized meeting")
			}
			for _, id := range all {
				want := 404
				if visible[id] {
					want = 200
				}
				result := h.request(a.client, h.second, "GET", "/v1/meetings/"+id, "", a.credential)
				accountsPostgresStatus(t, result, want)
				accountsPostgresPrivate(t, result, a.credential == cli || a.credential == personal)
			}
		}()
	}
	for _, a := range []actor{actors[3], actors[5], actors[6], actors[7]} {
		accountsPostgresCode(t, h.request(a.client, h.first, "POST", "/v1/meetings", `{"title":"Cannot create"}`, a.credential), 403, "forbidden")
	}
	for _, a := range []actor{actors[5], actors[6], actors[7]} {
		accountsPostgresCode(t, h.request(a.client, h.first, "POST", "/v1/anonymous-meetings", `{"display_name":"Анна","title":"Cannot create"}`, a.credential), 403, "forbidden")
		accountsPostgresCode(t, h.request(a.client, h.first, "POST", "/v1/auth/prepare-anonymous", `{}`, a.credential), 403, "forbidden")
	}
	for _, a := range []actor{actors[1], actors[2], actors[3]} {
		for _, action := range []string{"start", "end", "cancel", "join"} {
			accountsPostgresCode(t, h.request(a.client, h.first, "POST", "/v1/meetings/"+accountMeeting.ID+"/"+action, `{}`, a.credential), 404, "not_found")
		}
	}
	for _, action := range []string{"start", "end", "cancel"} {
		for _, a := range []actor{actors[5], actors[6]} {
			accountsPostgresCode(t, h.request(a.client, h.first, "POST", "/v1/meetings/"+accountMeeting.ID+"/"+action, `{}`, a.credential), 403, "forbidden")
		}
		accountsPostgresCode(t, h.request(ownerBrowser, h.first, "POST", "/v1/meetings/"+owner.MeetingID+"/"+action, `{}`, anonymousGuest), 403, "forbidden")
	}
	accountsPostgresCode(t, h.request(accountBrowser, h.first, "POST", "/v1/meetings/"+accountMeeting.ID+"/join", `{}`, account.SessionID), 409, "invalid_state")
	accountsPostgresStatus(t, h.request(accountBrowser, h.first, "POST", "/v1/meetings/"+accountMeeting.ID+"/start", `{}`, account.SessionID), 200)
	h.admission(accountBrowser, h.second, account.SessionID, accountMeeting.ID, account.Sub, account.DisplayName, true)
	// A JWT with the owner's exact subject and name remains a guest, even while
	// the owner's cookie is sent on the same HTTP request.
	h.admission(accountBrowser, h.second, guest, accountMeeting.ID, account.Sub, account.DisplayName, false)
	h.admission(accountBrowser, h.second, personal, accountMeeting.ID, "personal_"+strings.TrimPrefix(account.Sub, "acct_"), "", false)
	accountsPostgresStatus(t, h.request(ownerBrowser, h.first, "POST", "/v1/meetings/"+owner.MeetingID+"/start", `{}`, owner.SessionID), 200)
	h.admission(ownerBrowser, h.second, owner.SessionID, owner.MeetingID, owner.Sub, owner.DisplayName, true)
	h.admission(ownerBrowser, h.second, anonymousGuest, owner.MeetingID, owner.Sub, owner.DisplayName, false)
	accountsPostgresStatus(t, h.request(accountBrowser, h.first, "POST", "/v1/meetings/"+accountMeeting.ID+"/end", `{}`, account.SessionID), 200)
	accountsPostgresStatus(t, h.request(ownerBrowser, h.first, "POST", "/v1/meetings/"+owner.MeetingID+"/end", `{}`, owner.SessionID), 200)
	accountsPostgresStatus(t, h.request(accountBrowser, h.first, "POST", "/v1/meetings/"+secondMeeting.ID+"/cancel", `{}`, account.SessionID), 200)
	accountsPostgresStatus(t, h.request(accountBrowser, h.first, "POST", "/v1/meetings/"+cliMeeting.ID+"/cancel", `{}`, cli), 200)
	// Named guest JWTs cannot read keys, even if they use the owner's name and ID.
	// Owners and legacy unnamed invitations retain their existing key access.
	if _, err := h.admin.Exec(h.ctx, `UPDATE meetings SET manifest_key='recordings/'||meeting_id||'/manifest.json',media_key='recordings/'||meeting_id||'/recording.webm' WHERE meeting_id=ANY($1::text[])`, []string{accountMeeting.ID, owner.MeetingID}); err != nil {
		t.Fatal(err)
	}
	for _, a := range []actor{actors[0], actors[3], actors[5], actors[7]} {
		id := accountMeeting.ID
		if a.name == "anonymous" || a.name == "guest-with-owner-cookie" {
			id = owner.MeetingID
		}
		for _, path := range []string{"/v1/meetings", "/v1/meetings/" + id} {
			result := h.request(a.client, h.second, "GET", path, "", a.credential)
			accountsPostgresStatus(t, result, 200)
			isOwner := a.credential == account.SessionID || a.credential == owner.SessionID
			accountsPostgresPrivate(t, result, isOwner)
			if isOwner && (!strings.Contains(string(result.body), id+"/manifest.json") || !strings.Contains(string(result.body), id+"/recording.webm")) {
				t.Fatal("named owner lost their recording keys")
			}
		}
	}
	personalRead := h.request(accountBrowser, h.second, "GET", "/v1/meetings/"+accountMeeting.ID, "", personal)
	accountsPostgresStatus(t, personalRead, 200)
	if !strings.Contains(string(personalRead.body), "recordings/") {
		t.Fatal("personal invitation lost its existing recording-key contract")
	}
	_, _, activeOwner := h.bootstrap(ownerBrowser, h.second)
	if activeOwner != nil {
		t.Fatal("bootstrap advertises terminal anonymous ownership")
	}
	accountsPostgresStatus(t, h.request(ownerBrowser, h.second, "GET", "/v1/meetings/"+owner.MeetingID, "", owner.SessionID), 200)
}

func TestAccountsPostgresWebSocketDeliveryMatrix(t *testing.T) {
	h := newAccountsPostgres(t, true)
	aBrowser := accountsPostgresClient(t, h.first)
	a := h.register(aBrowser, h.email(), "Анна")
	bBrowser := accountsPostgresClient(t, h.second)
	b := h.register(bBrowser, h.email(), "Борис")
	am := h.meeting(aBrowser, h.first, a.SessionID)
	amOther := h.meeting(aBrowser, h.first, a.SessionID)
	bm := h.meeting(bBrowser, h.first, b.SessionID)
	cli := h.token(Principal{UserID: a.Sub, Organizer: true})
	cm := h.meeting(aBrowser, h.first, cli)
	ownerBrowser := accountsPostgresClient(t, h.first)
	prepared := h.prepare(ownerBrowser)
	created := h.anonymous(ownerBrowser, prepared, h.title())
	accountsPostgresStatus(t, created, 201)
	owner := accountsPostgresProfile(t, created, "anonymous")
	guest := h.token(Principal{UserID: a.Sub, DisplayName: a.DisplayName, MeetingID: am.ID})
	// The owner cookie must not redirect this JWT invitation to its own meeting.
	anonGuest := h.token(Principal{UserID: owner.Sub, DisplayName: owner.DisplayName, MeetingID: am.ID})
	// Start this listener after fixture commits so initial creation events cannot
	// race the first auth frame. All later events come from another API instance.
	watch := h.server(true)
	sockets := map[string]*websocket.Conn{}
	for _, c := range []struct {
		name    string
		browser *http.Client
		frame   any
	}{
		{"account", aBrowser, map[string]string{"type": "session", "session_id": a.SessionID}},
		{"other", bBrowser, map[string]string{"type": "session", "session_id": b.SessionID}},
		{"owner", ownerBrowser, map[string]string{"type": "session", "session_id": owner.SessionID}},
		{"cli", aBrowser, map[string]string{"type": "auth", "token": cli}},
		{"guest", aBrowser, map[string]string{"type": "auth", "token": guest}},
		{"anonymous-guest", ownerBrowser, map[string]string{"type": "auth", "token": anonGuest}},
	} {
		socket := h.dial(c.browser, watch, c.frame)
		lobbyWant(t, socket, lobbyEvent{Type: "sync"})
		sockets[c.name] = socket
	}
	barrier := func() {
		t.Helper()
		if _, err := h.admin.Exec(h.ctx, `SELECT pg_notify('vks_lobby','created:'||id) FROM unnest($1::text[]) AS ids(id)`, []string{am.ID, bm.ID, cm.ID, owner.MeetingID}); err != nil {
			t.Fatal(err)
		}
		for _, socket := range sockets {
			lobbyWant(t, socket, lobbyEvent{Type: "sync"})
		}
	}
	barrier()
	for _, transition := range []struct {
		browser                       *http.Client
		credential, id, action, state string
		recipients                    []string
	}{
		{aBrowser, a.SessionID, am.ID, "start", "live", []string{"account", "guest", "anonymous-guest"}},
		{aBrowser, a.SessionID, amOther.ID, "cancel", "cancelled", []string{"account"}},
		{ownerBrowser, owner.SessionID, owner.MeetingID, "start", "live", []string{"owner"}},
		{aBrowser, cli, cm.ID, "cancel", "cancelled", []string{"cli"}},
		{bBrowser, b.SessionID, bm.ID, "cancel", "cancelled", []string{"other"}},
		{aBrowser, a.SessionID, am.ID, "end", "ended", []string{"account", "guest", "anonymous-guest"}},
		{ownerBrowser, owner.SessionID, owner.MeetingID, "end", "ended", []string{"owner"}},
	} {
		accountsPostgresStatus(t, h.request(transition.browser, h.first, "POST", "/v1/meetings/"+transition.id+"/"+transition.action, `{}`, transition.credential), 200)
		for _, name := range transition.recipients {
			lobbyWant(t, sockets[name], lobbyEvent{Type: "state", MeetingID: transition.id, State: transition.state})
		}
		barrier()
		// Repeating an already completed action must not send a duplicate push.
		accountsPostgresStatus(t, h.request(transition.browser, h.first, "POST", "/v1/meetings/"+transition.id+"/"+transition.action, `{}`, transition.credential), 200)
		barrier()
	}
	// Revoking cookies closes only session-framed sockets. JWT-framed clients
	// that sent those same cookies at handshake retain their own invitations.
	accountsPostgresStatus(t, h.request(aBrowser, h.first, "POST", "/v1/auth/logout", `{}`, a.SessionID), 204)
	lobbyClosed(t, sockets["account"], 4401)
	delete(sockets, "account")
	barrier()
	h.prepare(ownerBrowser)
	lobbyClosed(t, sockets["owner"], 4401)
	delete(sockets, "owner")
	barrier()
}
