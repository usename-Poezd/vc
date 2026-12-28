package meetings

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func (h *accountsPostgres) anonymousAbsent(title, selector string) {
	h.t.Helper()
	var meetings int
	var meetingID, name *string
	if err := h.admin.QueryRow(h.ctx, `SELECT count(*) FROM meetings WHERE title=$1`, title).Scan(&meetings); err != nil {
		h.t.Fatal(err)
	}
	if err := h.admin.QueryRow(h.ctx, `SELECT meeting_id,display_name FROM web_sessions WHERE session_id=$1`, selector).Scan(&meetingID, &name); err != nil {
		h.t.Fatal(err)
	}
	if meetings != 0 || meetingID != nil || name != nil {
		h.t.Fatal("failed creation left a meeting or consumed its prepared session")
	}
	if h.place.starts.Load() != 0 || h.place.joins.Load() != 0 {
		h.t.Fatal("rejected anonymous creation allocated an SFU")
	}
}

func TestAnonymousPostgresFlagAndRecovery(t *testing.T) {
	h := newAccountsPostgres(t, true)
	disabled := h.server(false)
	browser := accountsPostgresClient(t, h.first)
	title := h.title()
	for _, path := range []string{"/v1/auth/prepare-anonymous", "/v1/anonymous-meetings"} {
		body := `{}`
		if path == "/v1/anonymous-meetings" {
			body = accountsPostgresJSON(t, map[string]string{"display_name": "Анна", "title": title})
		}
		result := h.request(browser, disabled, "POST", path, body, "")
		accountsPostgresCode(t, result, 403, "anonymous_disabled")
		if len(result.cookies) != 0 {
			t.Fatal("disabled route issued a cookie")
		}
	}
	var count int
	if err := h.admin.QueryRow(h.ctx, `SELECT count(*) FROM meetings WHERE title=$1`, title).Scan(&count); err != nil || count != 0 {
		t.Fatal("disabled creation inserted a meeting")
	}
	selector := h.prepare(browser)
	cookie := accountsPostgresCookie(t, browser, h.first, "vks_owner_local").Value
	result := h.request(browser, disabled, "POST", "/v1/anonymous-meetings", accountsPostgresJSON(t, map[string]string{"display_name": "Анна", "title": title}), selector)
	accountsPostgresCode(t, result, 403, "anonymous_disabled")
	h.anonymousAbsent(title, selector)
	accountsPostgresCode(t, h.request(browser, disabled, "POST", "/v1/auth/prepare-anonymous", `{}`, ""), 403, "anonymous_disabled")
	if accountsPostgresCookie(t, browser, h.first, "vks_owner_local").Value != cookie {
		t.Fatal("disabled preparation replaced the owner cookie")
	}
	created := h.anonymous(browser, selector, title)
	accountsPostgresStatus(t, created, 201)
	owner := accountsPostgresProfile(t, created, "anonymous")
	if owner.SessionID != selector || owner.DisplayName != "Анна" || !strings.HasPrefix(owner.Sub, "anon_") || created.header.Get("Location") != "/v1/meetings/"+owner.MeetingID {
		t.Fatal("anonymous creation did not promote the prepared identity")
	}
	// Treat the creation response as lost: a new tab knows only browser cookies.
	newTab := accountsPostgresCopyBrowser(t, browser, h.first, disabled)
	allow, account, restored := h.bootstrap(newTab, disabled)
	if allow || account != nil || restored == nil || *restored != owner {
		t.Fatal("disabled flag prevented recovery after a lost creation response")
	}
	var state, kind, storedOwner string
	var participants int
	var createdAt, expiresAt time.Time
	if err := h.admin.QueryRow(h.ctx, `SELECT m.meeting_state,m.owner_kind,m.owner_user_id,m.created_at,s.expires_at,(SELECT count(*) FROM meeting_participants p WHERE p.meeting_id=m.meeting_id) FROM meetings m JOIN web_sessions s ON s.meeting_id=m.meeting_id WHERE m.meeting_id=$1`, owner.MeetingID).Scan(&state, &kind, &storedOwner, &createdAt, &expiresAt, &participants); err != nil {
		t.Fatal(err)
	}
	if state != "scheduled" || kind != "anonymous" || storedOwner != owner.Sub || participants != 0 || !expiresAt.Equal(createdAt.Add(27*time.Hour+30*time.Minute)) || !owner.ExpiresAt.Equal(expiresAt) || h.place.starts.Load() != 0 || h.place.joins.Load() != 0 {
		t.Fatal("anonymous creation changed lifecycle, admission, or absolute owner expiry")
	}
	accountsPostgresCode(t, h.request(newTab, disabled, "POST", "/v1/anonymous-meetings", accountsPostgresJSON(t, map[string]string{"display_name": "Анна", "title": h.title()}), selector), 403, "anonymous_disabled")
	// Existing ownership, public guest issuance, admission and push delivery do
	// not depend on the creation flag after a process is restarted with false.
	watchServer := h.server(false)
	watch := h.dial(newTab, watchServer, map[string]string{"type": "session", "session_id": owner.SessionID})
	lobbyWant(t, watch, lobbyEvent{Type: "sync"})
	accountsPostgresStatus(t, h.request(newTab, disabled, "POST", "/v1/meetings/"+owner.MeetingID+"/start", `{}`, owner.SessionID), 200)
	lobbyWant(t, watch, lobbyEvent{Type: "state", MeetingID: owner.MeetingID, State: "live"})
	guestResponse := h.request(accountsPostgresClient(t, disabled), disabled, "POST", "/v1/meetings/"+owner.MeetingID+"/guest", `{"display_name":"Гость"}`, "")
	accountsPostgresStatus(t, guestResponse, 200)
	var guest struct {
		Token string `json:"token"`
	}
	if json.Unmarshal(guestResponse.body, &guest) != nil || guest.Token == "" {
		t.Fatal("disabled flag prevented guest issuance")
	}
	h.mu.Lock()
	guestPrincipal := h.tokens[guest.Token]
	h.mu.Unlock()
	h.admission(newTab, disabled, owner.SessionID, owner.MeetingID, owner.Sub, owner.DisplayName, true)
	h.admission(accountsPostgresClient(t, disabled), disabled, guest.Token, owner.MeetingID, guestPrincipal.UserID, "Гость", false)
	accountsPostgresStatus(t, h.request(newTab, disabled, "POST", "/v1/meetings/"+owner.MeetingID+"/end", `{}`, owner.SessionID), 200)
	lobbyWant(t, watch, lobbyEvent{Type: "state", MeetingID: owner.MeetingID, State: "ended"})
	accountsPostgresStatus(t, h.request(newTab, disabled, "GET", "/v1/meetings/"+owner.MeetingID, "", owner.SessionID), 200)
}

func TestAnonymousPostgresPreparationAndReplacement(t *testing.T) {
	h := newAccountsPostgres(t, true)
	browser := accountsPostgresClient(t, h.first)
	selector := h.prepare(browser)
	cookie := accountsPostgresCookie(t, browser, h.first, "vks_owner_local").Value
	var preparedExpiry time.Time
	if err := h.admin.QueryRow(h.ctx, `SELECT expires_at FROM web_sessions WHERE session_id=$1`, selector).Scan(&preparedExpiry); err != nil {
		t.Fatal(err)
	}
	if preparedExpiry.Before(time.Now().Add(9*time.Minute)) || preparedExpiry.After(time.Now().Add(10*time.Minute+time.Second)) {
		t.Fatal("preparation did not use a ten-minute lifetime")
	}
	if same := h.prepare(browser); same != selector || accountsPostgresCookie(t, browser, h.first, "vks_owner_local").Value != cookie {
		t.Fatal("repeated preparation replaced a usable staging session")
	}
	var sameExpiry time.Time
	if err := h.admin.QueryRow(h.ctx, `SELECT expires_at FROM web_sessions WHERE session_id=$1`, selector).Scan(&sameExpiry); err != nil || !sameExpiry.Equal(preparedExpiry) {
		t.Fatal("repeated preparation extended the staging lifetime")
	}
	_, account, owner := h.bootstrap(browser, h.second)
	if account != nil || owner != nil {
		t.Fatal("bootstrap offers a staging session as an owner")
	}
	accountsPostgresCode(t, h.request(browser, h.second, "GET", "/v1/meetings", "", selector), 401, "unauthenticated")
	missingTitle := h.title()
	accountsPostgresCode(t, h.anonymous(accountsPostgresClient(t, h.first), selector, missingTitle), 401, "unauthenticated")
	h.anonymousAbsent(missingTitle, selector)
	title := h.title()
	created := h.anonymous(browser, selector, title)
	accountsPostgresStatus(t, created, 201)
	original := accountsPostgresProfile(t, created, "anonymous")
	accountsPostgresCode(t, h.request(browser, h.first, "POST", "/v1/auth/prepare-anonymous", `{}`, ""), 409, "anonymous_exists")
	accountsPostgresCode(t, h.anonymous(browser, selector, h.title()), 409, "anonymous_exists")
	if accountsPostgresCookie(t, browser, h.first, "vks_owner_local").Value != cookie {
		t.Fatal("used preparation replaced the only owner cookie")
	}
	accountsPostgresStatus(t, h.request(browser, h.first, "POST", "/v1/meetings/"+original.MeetingID+"/cancel", `{}`, selector), 200)
	stale := accountsPostgresCopyBrowser(t, browser, h.first, h.second)
	watch := h.server(true)
	oldSocket := h.dial(browser, watch, map[string]string{"type": "session", "session_id": selector})
	lobbyWant(t, oldSocket, lobbyEvent{Type: "sync"})
	next := h.prepare(browser)
	if next == selector || accountsPostgresCookie(t, browser, h.first, "vks_owner_local").Value == cookie {
		t.Fatal("new creation reused the terminal owner's secret or selector")
	}
	lobbyClosed(t, oldSocket, 4401)
	accountsPostgresCode(t, h.request(stale, h.second, "GET", "/v1/meetings/"+original.MeetingID, "", selector), 401, "unauthenticated")
	created = h.anonymous(browser, next, h.title())
	accountsPostgresStatus(t, created, 201)
	replacement := accountsPostgresProfile(t, created, "anonymous")
	if replacement.MeetingID == original.MeetingID || replacement.Sub == original.Sub || replacement.SessionID != next {
		t.Fatal("new anonymous meeting reused the original owner or meeting")
	}
	// An expired staging cookie cannot insert a meeting, even if its browser
	// still presents the correct selector and secret.
	expiredBrowser := accountsPostgresClient(t, h.first)
	expired := h.prepare(expiredBrowser)
	if _, err := h.admin.Exec(h.ctx, `UPDATE web_sessions SET expires_at=statement_timestamp()-interval '1 second' WHERE session_id=$1`, expired); err != nil {
		t.Fatal(err)
	}
	expiredTitle := h.title()
	accountsPostgresCode(t, h.anonymous(expiredBrowser, expired, expiredTitle), 401, "unauthenticated")
	h.anonymousAbsent(expiredTitle, expired)
}

func TestAnonymousPostgresPreparedSessionRace(t *testing.T) {
	h := newAccountsPostgres(t, true)
	browser := accountsPostgresClient(t, h.first)
	selector := h.prepare(browser)
	second := accountsPostgresCopyBrowser(t, browser, h.first, h.second)
	title := h.title()
	body := accountsPostgresJSON(t, map[string]any{"display_name": " Анна ", "title": title, "default_permissions": map[string]bool{"microphone": true, "camera": false, "screen": true}})
	clients := []*http.Client{browser, second}
	servers := []*httptest.Server{h.first, h.second}
	results := make(chan accountsPostgresResponse, 2)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 2 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results <- h.request(clients[i], servers[i], "POST", "/v1/anonymous-meetings", body, selector)
		}(i)
	}
	close(start)
	wg.Wait()
	close(results)
	counts := map[int]int{}
	var winner accountsPostgresSession
	for result := range results {
		counts[result.status]++
		switch result.status {
		case 201:
			winner = accountsPostgresProfile(t, result, "anonymous")
		case 409:
			accountsPostgresCode(t, result, 409, "anonymous_exists")
		default:
			t.Fatalf("prepared-session race returned HTTP %d", result.status)
		}
	}
	if counts[201] != 1 || counts[409] != 1 {
		t.Fatal("two simultaneous creations did not have one winner")
	}
	var meetings, sessions, participants int
	var microphone, camera, screen bool
	if err := h.admin.QueryRow(h.ctx, `SELECT count(*) FROM meetings WHERE title=$1`, title).Scan(&meetings); err != nil {
		t.Fatal(err)
	}
	if err := h.admin.QueryRow(h.ctx, `SELECT count(*) FROM web_sessions WHERE meeting_id=$1`, winner.MeetingID).Scan(&sessions); err != nil {
		t.Fatal(err)
	}
	if err := h.admin.QueryRow(h.ctx, `SELECT default_microphone,default_camera,default_screen,(SELECT count(*) FROM meeting_participants WHERE meeting_id=$1) FROM meetings WHERE meeting_id=$1`, winner.MeetingID).Scan(&microphone, &camera, &screen, &participants); err != nil {
		t.Fatal(err)
	}
	if meetings != 1 || sessions != 1 || participants != 0 || !microphone || camera || !screen || h.place.starts.Load() != 0 || h.place.joins.Load() != 0 {
		t.Fatal("race did not atomically create one scheduled meeting with exact defaults and no admission")
	}
	_, _, restored := h.bootstrap(second, h.second)
	if restored == nil || *restored != winner {
		t.Fatal("race loser cannot recover the winning creation")
	}
}

func TestAnonymousPostgresCreationRollback(t *testing.T) {
	for _, phase := range []string{"insert", "attach", "commit"} {
		t.Run(phase, func(t *testing.T) {
			h := newAccountsPostgres(t, true)
			browser := accountsPostgresClient(t, h.first)
			selector := h.prepare(browser)
			title := h.title()
			cookie := accountsPostgresCookie(t, browser, h.first, "vks_owner_local").Value
			function := pgx.Identifier{h.schema, "reject_creation"}.Sanitize()
			trigger := pgx.Identifier{"reject_" + h.schema}.Sanitize()
			table := "meetings"
			predicate := "NEW.title='" + strings.ReplaceAll(title, "'", "''") + "'"
			definition := "BEFORE INSERT"
			if phase != "insert" {
				table = "web_sessions"
				predicate = "NEW.session_id='" + strings.ReplaceAll(selector, "'", "''") + "' AND NEW.meeting_id IS NOT NULL"
				definition = "BEFORE UPDATE"
			}
			constraint := ""
			if phase == "commit" {
				constraint = "CONSTRAINT "
				definition = "AFTER UPDATE"
			}
			deferred := ""
			if phase == "commit" {
				deferred = " DEFERRABLE INITIALLY DEFERRED"
			}
			sql := `CREATE FUNCTION ` + function + `() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected creation rollback'; END $$; CREATE ` + constraint + `TRIGGER ` + trigger + ` ` + definition + ` ON ` + table + deferred + ` FOR EACH ROW WHEN (` + predicate + `) EXECUTE FUNCTION ` + function + `() `
			if _, err := h.admin.Exec(h.ctx, sql); err != nil {
				t.Fatal("installing scoped failure injection:", err)
			}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if _, err := h.admin.Exec(ctx, `DROP TRIGGER IF EXISTS `+trigger+` ON `+table+`; DROP FUNCTION `+function+`() `); err != nil {
					t.Error("cleaning scoped failure injection:", err)
				}
			})
			result := h.anonymous(browser, selector, title)
			accountsPostgresCode(t, result, 503, "dependency_unavailable")
			if len(result.cookies) != 0 || accountsPostgresCookie(t, browser, h.first, "vks_owner_local").Value != cookie {
				t.Fatal("uncommitted creation issued or changed a cookie")
			}
			h.anonymousAbsent(title, selector)
			if _, err := h.admin.Exec(h.ctx, `DROP TRIGGER `+trigger+` ON `+table); err != nil {
				t.Fatal(err)
			}
			retry := h.anonymous(browser, selector, title)
			accountsPostgresStatus(t, retry, 201)
			profile := accountsPostgresProfile(t, retry, "anonymous")
			if profile.SessionID != selector {
				t.Fatal("rollback made the prepared session unusable")
			}
		})
	}
}

func TestAnonymousPostgresLastInstallationPlaceRace(t *testing.T) {
	h := newAccountsPostgres(t, true)
	var existing int
	if err := h.admin.QueryRow(h.ctx, `SELECT count(*) FROM meetings WHERE owner_kind='anonymous' AND meeting_state IN ('scheduled','live')`).Scan(&existing); err != nil {
		t.Fatal(err)
	}
	if existing > 19 {
		t.Fatal("disposable database has no room for an isolated last-place fixture; unrelated meetings are not removed")
	}
	for i := existing; i < 19; i++ {
		id := "quota_" + strings.TrimPrefix(h.schema, "account_test_") + "_" + string(rune('a'+i))
		h.ids = append(h.ids, id)
		if _, err := h.admin.Exec(h.ctx, `INSERT INTO meetings(meeting_id,title,owner_user_id,owner_kind) VALUES ($1,'Quota fixture',$2,'anonymous')`, id, "anon_"+id); err != nil {
			t.Fatal(err)
		}
	}
	first := accountsPostgresClient(t, h.first)
	second := accountsPostgresClient(t, h.second)
	selectors := []string{h.prepare(first), h.prepare(second)}
	clients := []*http.Client{first, second}
	servers := []*httptest.Server{h.first, h.second}
	titles := []string{h.title(), h.title()}
	type outcome struct {
		i        int
		response accountsPostgresResponse
	}
	results := make(chan outcome, 2)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 2 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			body := accountsPostgresJSON(t, map[string]string{"display_name": "Анна", "title": titles[i]})
			results <- outcome{i, h.request(clients[i], servers[i], "POST", "/v1/anonymous-meetings", body, selectors[i])}
		}(i)
	}
	close(start)
	wg.Wait()
	close(results)
	winner, loser := -1, -1
	var owner accountsPostgresSession
	for result := range results {
		switch result.response.status {
		case 201:
			if winner != -1 {
				t.Fatal("installation quota admitted two contenders for the last place")
			}
			winner = result.i
			owner = accountsPostgresProfile(t, result.response, "anonymous")
		case 429:
			loser = result.i
			accountsPostgresCode(t, result.response, 429, "rate_limited")
			if result.response.header.Get("Retry-After") != "60" || len(result.response.cookies) != 0 {
				t.Fatal("quota rejection lacks Retry-After or changes the owner cookie")
			}
		default:
			t.Fatalf("last-place race returned HTTP %d", result.response.status)
		}
	}
	if winner == -1 || loser == -1 {
		t.Fatal("last-place race did not have exactly one winner and one rejected request")
	}
	h.anonymousAbsent(titles[loser], selectors[loser])
	if err := h.admin.QueryRow(h.ctx, `SELECT count(*) FROM meetings WHERE owner_kind='anonymous' AND meeting_state IN ('scheduled','live')`).Scan(&existing); err != nil || existing != 20 {
		t.Fatal("installation quota did not stop at twenty meetings")
	}
	accountsPostgresCode(t, h.anonymous(clients[loser], selectors[loser], titles[loser]), 429, "rate_limited")
	h.anonymousAbsent(titles[loser], selectors[loser])
	// Cancellation releases capacity without consuming the rejected browser's
	// staging row. Retrying that very selector must now succeed.
	accountsPostgresStatus(t, h.request(clients[winner], h.first, "POST", "/v1/meetings/"+owner.MeetingID+"/cancel", `{}`, owner.SessionID), 200)
	accountsPostgresStatus(t, h.anonymous(clients[loser], selectors[loser], titles[loser]), 201)
	if err := h.admin.QueryRow(h.ctx, `SELECT count(*) FROM meetings WHERE owner_kind='anonymous' AND meeting_state IN ('scheduled','live')`).Scan(&existing); err != nil || existing != 20 {
		t.Fatal("released quota place was not reused exactly once")
	}
	if h.place.starts.Load() != 0 || h.place.joins.Load() != 0 {
		t.Fatal("quota checks or scheduled creation reserved an SFU")
	}
}
