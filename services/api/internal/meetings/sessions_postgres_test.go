package meetings

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func accountsPostgresCopyBrowser(t *testing.T, client *http.Client, from, to *httptest.Server) *http.Client {
	t.Helper()
	copy := accountsPostgresClient(t, to)
	u, err := url.Parse(from.URL + "/v1/auth/session")
	if err != nil {
		t.Fatal(err)
	}
	cookies := client.Jar.Cookies(u)
	for _, cookie := range cookies {
		cookie.Path = "/v1/"
	}
	v, err := url.Parse(to.URL + "/v1/auth/session")
	if err != nil {
		t.Fatal(err)
	}
	copy.Jar.SetCookies(v, cookies)
	return copy
}

func TestAccountsPostgresReplacementLogoutAndOtherDevice(t *testing.T) {
	h := newAccountsPostgres(t, true)
	browser := accountsPostgresClient(t, h.first)
	email := h.email()
	first := h.register(browser, email, "Анна")
	device := accountsPostgresClient(t, h.second)
	loginBody := accountsPostgresJSON(t, map[string]string{"email": email, "password": "integration password 123"})
	login := h.request(device, h.second, "POST", "/v1/auth/login", loginBody, "")
	accountsPostgresStatus(t, login, 200)
	otherDevice := accountsPostgresProfile(t, login, "account")
	prepared := h.prepare(browser)
	created := h.anonymous(browser, prepared, h.title())
	accountsPostgresStatus(t, created, 201)
	owner := accountsPostgresProfile(t, created, "anonymous")
	ownerCookie := accountsPostgresCookie(t, browser, h.first, "vks_owner_local").Value
	stale := accountsPostgresCopyBrowser(t, browser, h.first, h.second)
	watch := h.server(true)
	oldSocket := h.dial(browser, watch, map[string]string{"type": "session", "session_id": first.SessionID})
	lobbyWant(t, oldSocket, lobbyEvent{Type: "sync"})
	deviceSocket := h.dial(device, watch, map[string]string{"type": "session", "session_id": otherDevice.SessionID})
	lobbyWant(t, deviceSocket, lobbyEvent{Type: "sync"})
	ownerSocket := h.dial(browser, watch, map[string]string{"type": "session", "session_id": owner.SessionID})
	lobbyWant(t, ownerSocket, lobbyEvent{Type: "sync"})
	// Registering another account in the same browser revokes only its prior
	// account session, and sends the revocation to a different API's LISTEN.
	replacementEmail := h.email()
	replacement := h.register(browser, replacementEmail, "Борис")
	lobbyClosed(t, oldSocket, 4401)
	accountsPostgresCode(t, h.request(stale, h.second, "GET", "/v1/meetings", "", first.SessionID), 401, "unauthenticated")
	accountsPostgresStatus(t, h.request(device, h.second, "GET", "/v1/meetings", "", otherDevice.SessionID), 200)
	_, account, anonymous := h.bootstrap(browser, h.second)
	if account == nil || account.SessionID != replacement.SessionID || anonymous == nil || *anonymous != owner || accountsPostgresCookie(t, browser, h.first, "vks_owner_local").Value != ownerCookie {
		t.Fatal("account replacement changed another browser identity")
	}
	var oldCount, deviceCount, ownerCount int
	if err := h.admin.QueryRow(h.ctx, `SELECT count(*) FILTER(WHERE session_id=$1),count(*) FILTER(WHERE session_id=$2),count(*) FILTER(WHERE session_id=$3) FROM web_sessions WHERE session_id=ANY($4::text[])`, first.SessionID, otherDevice.SessionID, owner.SessionID, []string{first.SessionID, otherDevice.SessionID, owner.SessionID}).Scan(&oldCount, &deviceCount, &ownerCount); err != nil || oldCount != 0 || deviceCount != 1 || ownerCount != 1 {
		t.Fatal("account replacement revoked the wrong persisted sessions")
	}
	// Login also replaces the current browser session and notifies sockets.
	replacementSocket := h.dial(browser, watch, map[string]string{"type": "session", "session_id": replacement.SessionID})
	lobbyWant(t, replacementSocket, lobbyEvent{Type: "sync"})
	login = h.request(browser, h.first, "POST", "/v1/auth/login", loginBody, "")
	accountsPostgresStatus(t, login, 200)
	current := accountsPostgresProfile(t, login, "account")
	if current.Sub != first.Sub || current.SessionID == first.SessionID || current.SessionID == otherDevice.SessionID {
		t.Fatal("login did not issue a new session for the original account")
	}
	lobbyClosed(t, replacementSocket, 4401)
	accountsPostgresCode(t, h.request(browser, h.first, "GET", "/v1/meetings", "", replacement.SessionID), 401, "unauthenticated")
	currentSocket := h.dial(browser, watch, map[string]string{"type": "session", "session_id": current.SessionID})
	lobbyWant(t, currentSocket, lobbyEvent{Type: "sync"})
	loggedOutCopy := accountsPostgresCopyBrowser(t, browser, h.first, h.second)
	logout := h.request(browser, h.first, "POST", "/v1/auth/logout", `{}`, current.SessionID)
	accountsPostgresStatus(t, logout, 204)
	if len(logout.body) != 0 || len(logout.cookies) != 1 || logout.cookies[0].Name != "vks_account_local" || logout.cookies[0].Path != "/v1/" || logout.cookies[0].MaxAge >= 0 {
		t.Fatal("logout did not clear just the account cookie with the original path")
	}
	lobbyClosed(t, currentSocket, 4401)
	accountsPostgresCode(t, h.request(loggedOutCopy, h.second, "GET", "/v1/meetings", "", current.SessionID), 401, "unauthenticated")
	accountsPostgresStatus(t, h.request(browser, h.second, "POST", "/v1/auth/logout", `{}`, ""), 204)
	_, account, anonymous = h.bootstrap(browser, h.second)
	if account != nil || anonymous == nil || *anonymous != owner {
		t.Fatal("logout erased the anonymous owner or restored the account")
	}
	// Positive ordered barriers prove unrelated sockets survived both kinds of
	// replacement and logout, without a timing-dependent negative socket read.
	m := h.meeting(device, h.first, otherDevice.SessionID)
	lobbyWant(t, deviceSocket, lobbyEvent{Type: "sync"})
	accountsPostgresStatus(t, h.request(browser, h.first, "POST", "/v1/meetings/"+owner.MeetingID+"/cancel", `{}`, owner.SessionID), 200)
	lobbyWant(t, ownerSocket, lobbyEvent{Type: "state", MeetingID: owner.MeetingID, State: "cancelled"})
	accountsPostgresStatus(t, h.request(device, h.second, "GET", "/v1/meetings/"+m.ID, "", otherDevice.SessionID), 200)
}

func TestAccountsPostgresSessionExpiryAndWebSocketProtocol(t *testing.T) {
	h := newAccountsPostgres(t, false)
	browser := accountsPostgresClient(t, h.first)
	profile := h.register(browser, h.email(), "Анна")
	for _, frame := range []any{
		map[string]string{"type": "session", "session_id": profile.SessionID, "token": "mixed"},
		map[string]any{"type": "session", "session_id": profile.SessionID, "organizer": true},
		map[string]any{"type": "session", "session_id": nil},
	} {
		conn := h.dial(browser, h.second, frame)
		lobbyClosed(t, conn, 1008)
	}
	missing := h.dial(accountsPostgresClient(t, h.second), h.second, map[string]string{"type": "session", "session_id": profile.SessionID})
	lobbyClosed(t, missing, 4401)
	if _, err := h.admin.Exec(h.ctx, `UPDATE web_sessions SET expires_at=statement_timestamp()+interval '2 seconds' WHERE session_id=$1`, profile.SessionID); err != nil {
		t.Fatal(err)
	}
	conn := h.dial(browser, h.second, map[string]string{"type": "session", "session_id": profile.SessionID})
	lobbyWant(t, conn, lobbyEvent{Type: "sync"})
	lobbyClosed(t, conn, 4401)
	accountsPostgresCode(t, h.request(browser, h.first, "GET", "/v1/meetings", "", profile.SessionID), 401, "unauthenticated")
	_, account, anonymous := h.bootstrap(browser, h.second)
	if account != nil || anonymous != nil {
		t.Fatal("bootstrap restored an expired session")
	}
	conn = h.dial(browser, h.second, map[string]string{"type": "session", "session_id": profile.SessionID})
	lobbyClosed(t, conn, 4401)
}

func TestAccountsPostgresSecureCookie(t *testing.T) {
	h := newAccountsPostgres(t, false)
	email := h.email()
	registered := h.register(accountsPostgresClient(t, h.first), email, "Анна")
	secure := httptest.NewTLSServer(h.first.Config.Handler)
	t.Cleanup(secure.Close)
	browser := accountsPostgresClient(t, secure)
	login := h.request(browser, secure, "POST", "/v1/auth/login", accountsPostgresJSON(t, map[string]string{"email": email, "password": "integration password 123"}), "")
	accountsPostgresStatus(t, login, 200)
	profile := accountsPostgresProfile(t, login, "account")
	if profile.Sub != registered.Sub || len(login.cookies) != 1 {
		t.Fatal("HTTPS login changed identity or issued unexpected cookies")
	}
	cookie := login.cookies[0]
	if cookie.Name != "__Host-vks_account" || cookie.Path != "/" || !cookie.Secure || !cookie.HttpOnly || cookie.SameSite != http.SameSiteStrictMode || cookie.Domain != "" || cookie.MaxAge <= 0 || cookie.Expires.IsZero() {
		t.Fatal("HTTPS account cookie is not host-bound, strict and HttpOnly")
	}
	_, restored, _ := h.bootstrap(browser, secure)
	if restored == nil || *restored != profile {
		t.Fatal("HTTPS host cookie did not restore its session")
	}
}

func TestAccountsPostgresSessionDatabaseFailureIsNotLogout(t *testing.T) {
	h := newAccountsPostgres(t, true)
	browser := accountsPostgresClient(t, h.first)
	profile := h.register(browser, h.email(), "Анна")
	config := h.runtime.Config()
	config.ConnConfig.RuntimeParams["search_path"] = "pg_catalog"
	broken, err := pgxpool.NewWithConfig(h.ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(broken.Close)
	verify := func(string) (Principal, time.Time, error) { return Principal{}, time.Time{}, context.Canceled }
	lobby := NewLobby(h.ctx, broken, verify)
	t.Cleanup(lobby.Close)
	lobbyAvailable(t, lobby, 0)
	mux := http.NewServeMux()
	mux.Handle("/v1/lobby", lobby)
	mux.Handle("/", New(broken, h.place, func(*http.Request) (Principal, error) { return Principal{}, context.Canceled }, func(Principal) (string, error) { return "", context.Canceled }, true))
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	// An empty browser does not need SQL at all; a genuine cookie must not be
	// misreported as a successful logout when its dependency is unavailable.
	allow, account, anonymous := h.bootstrap(accountsPostgresClient(t, server), server)
	if !allow || account != nil || anonymous != nil {
		t.Fatal("empty-browser bootstrap required a database")
	}
	response := h.request(browser, server, "POST", "/v1/auth/session", `{}`, "")
	accountsPostgresCode(t, response, 503, "dependency_unavailable")
	if len(response.cookies) != 0 {
		t.Fatal("database failure cleared the account cookie")
	}
	accountsPostgresCode(t, h.request(browser, server, "GET", "/v1/meetings", "", profile.SessionID), 503, "dependency_unavailable")
	conn := h.dial(browser, server, map[string]string{"type": "session", "session_id": profile.SessionID})
	lobbyClosed(t, conn, 1013)
	_, restored, _ := h.bootstrap(browser, h.first)
	if restored == nil || *restored != profile {
		t.Fatal("failed dependency revoked a valid session")
	}
	var shape map[string]json.RawMessage
	if json.Unmarshal(response.body, &shape) != nil || len(shape) != 2 || !strings.Contains(string(shape["error"]), `"dependency_unavailable"`) {
		t.Fatal("database failure did not use the public error envelope")
	}
}
