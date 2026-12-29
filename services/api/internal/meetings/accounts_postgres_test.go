package meetings

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// These tests require an explicitly supplied, disposable, migrated database.
// HTTP transactions really commit and independent API instances really LISTEN.
// Only the limiter table is isolated: exhausting a public-operation bucket must
// not change the result of another test sharing the disposable database.
// All application queries still run with role=api and its migrated table grants.
type accountsPostgres struct {
	t        *testing.T
	ctx      context.Context
	admin    *pgxpool.Pool
	runtime  *pgxpool.Pool
	schema   string
	first    *httptest.Server
	second   *httptest.Server
	place    *accountsPostgresPlacement
	mu       sync.Mutex
	tokens   map[string]Principal
	emails   []string
	titles   []string
	ids      []string
	sessions []string
}

type accountsPostgresPlacement struct{ starts, joins atomic.Int32 }

func (p *accountsPostgresPlacement) Start(context.Context, string) (string, error) {
	p.starts.Add(1)
	return "origin", nil
}

func (*accountsPostgresPlacement) RecorderNode(root string) string { return root }
func (p *accountsPostgresPlacement) Join(_ context.Context, meeting, _, _ string, _ JoinIdentity) (Connection, error) {
	p.joins.Add(1)
	return Connection{MeetingID: meeting, NodeID: "edge", RootID: "origin", RootStartedAt: 1, BridgeSession: "command:instance", ExpiresAt: time.Now().Add(time.Minute), Token: "test-connection", AudioMode: "native"}, nil
}

type accountsPostgresSession struct {
	Kind        string    `json:"kind"`
	SessionID   string    `json:"session_id"`
	Sub         string    `json:"sub"`
	DisplayName string    `json:"display_name"`
	ExpiresAt   time.Time `json:"expires_at"`
	MeetingID   string    `json:"meeting_id,omitempty"`
}

type accountsPostgresResponse struct {
	status  int
	header  http.Header
	body    []byte
	cookies []*http.Cookie
}

func newAccountsPostgres(t *testing.T, allow bool) *accountsPostgres {
	t.Helper()
	databaseURL := os.Getenv("TEST_PERMISSION_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("requires explicitly supplied disposable migrated PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	admin, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		cancel()
		t.Fatal("opening fixture administrator:", err)
	}
	h := &accountsPostgres{t: t, ctx: ctx, admin: admin, schema: "account_test_" + strings.ToLower(rand.Text()), place: &accountsPostgresPlacement{}, tokens: make(map[string]Principal)}
	// Identifiers are generated locally, never derived from HTTP input.
	schema := pgx.Identifier{h.schema}.Sanitize()
	if _, err := admin.Exec(ctx, `CREATE SCHEMA `+schema+`; CREATE TABLE `+schema+`.web_limits (LIKE public.web_limits INCLUDING ALL); GRANT USAGE ON SCHEMA `+schema+` TO api; GRANT SELECT, INSERT, UPDATE(used), DELETE ON `+schema+`.web_limits TO api`); err != nil {
		admin.Close()
		cancel()
		t.Fatal("isolating limiter fixtures:", err)
	}
	t.Cleanup(func() {
		cleanup, done := context.WithTimeout(context.Background(), 10*time.Second)
		defer done()
		// Include each uniquely tagged title so a failed atomicity assertion does
		// not leave its unexpected orphan behind. Never delete unrelated rows.
		if _, err := admin.Exec(cleanup, `DELETE FROM meetings WHERE meeting_id=ANY($1::text[]) OR title=ANY($2::text[]) OR owner_user_id IN (SELECT user_id FROM accounts WHERE email=ANY($3::text[]))`, h.ids, h.titles, h.emails); err != nil {
			t.Error("cleaning own meetings:", err)
		}
		if _, err := admin.Exec(cleanup, `DELETE FROM web_sessions WHERE session_id=ANY($1::text[])`, h.sessions); err != nil {
			t.Error("cleaning own prepared sessions:", err)
		}
		if _, err := admin.Exec(cleanup, `DELETE FROM accounts WHERE email=ANY($1::text[])`, h.emails); err != nil {
			t.Error("cleaning own accounts:", err)
		}
		if h.runtime != nil {
			h.runtime.Close()
		}
		if _, err := admin.Exec(cleanup, `DROP TABLE `+schema+`.web_limits; DROP SCHEMA `+schema); err != nil {
			t.Error("cleaning own limiter schema:", err)
		}
		admin.Close()
		cancel()
	})
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.RuntimeParams["role"] = "api"
	config.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	config.MaxConns = 8
	h.runtime, err = pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	h.first = h.server(allow)
	h.second = h.server(allow)
	return h
}

func (h *accountsPostgres) server(allow bool) *httptest.Server {
	h.t.Helper()
	verify := func(token string) (Principal, time.Time, error) {
		h.mu.Lock()
		p, ok := h.tokens[token]
		h.mu.Unlock()
		if !ok {
			return Principal{}, time.Time{}, errors.New("invalid test credential")
		}
		return p, time.Now().Add(time.Hour), nil
	}
	lobby := NewLobby(h.ctx, h.runtime, verify)
	h.t.Cleanup(lobby.Close)
	lobbyAvailable(h.t, lobby, 0)
	mux := http.NewServeMux()
	mux.Handle("/v1/lobby", lobby)
	mux.Handle("/", New(h.runtime, h.place, func(r *http.Request) (Principal, error) {
		p, _, err := verify(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		return p, err
	}, func(p Principal) (string, error) {
		return h.token(p), nil
	}, allow))
	s := httptest.NewServer(mux)
	h.t.Cleanup(s.Close)
	return s
}

func (h *accountsPostgres) token(p Principal) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	token := "test_" + rand.Text()
	h.tokens[token] = p
	return token
}

func accountsPostgresClient(t *testing.T, s *httptest.Server) *http.Client {
	t.Helper()
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	client := *s.Client()
	client.Jar = jar
	client.Timeout = 15 * time.Second
	return &client
}

func accountsPostgresJSON(t *testing.T, value any) string {
	t.Helper()
	body, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func (h *accountsPostgres) request(client *http.Client, s *httptest.Server, method, path, body, credential string) accountsPostgresResponse {
	h.t.Helper()
	r, err := http.NewRequestWithContext(h.ctx, method, s.URL+path, strings.NewReader(body))
	if err != nil {
		h.t.Fatal(err)
	}
	r.Header.Set("Origin", s.URL)
	r.Header.Set("Content-Type", "application/json")
	if strings.HasPrefix(credential, "ses_") {
		r.Header.Set("X-VKS-Session", credential)
	} else if credential != "" {
		r.Header.Set("Authorization", "Bearer "+credential)
	}
	response, err := client.Do(r)
	if err != nil {
		h.t.Fatal("HTTP request failed:", err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		h.t.Fatal("reading HTTP response:", err)
	}
	if response.Header.Get("Cache-Control") != "no-store" {
		h.t.Fatal("response is missing Cache-Control: no-store")
	}
	return accountsPostgresResponse{response.StatusCode, response.Header.Clone(), data, response.Cookies()}
}

func accountsPostgresStatus(t *testing.T, r accountsPostgresResponse, want int) {
	t.Helper()
	if r.status != want {
		// Never print response bodies, cookie values, request data, or tokens.
		t.Fatalf("HTTP status=%d, want=%d", r.status, want)
	}
}

func accountsPostgresCode(t *testing.T, r accountsPostgresResponse, status int, code string) {
	t.Helper()
	accountsPostgresStatus(t, r, status)
	var body struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(r.body, &body); err != nil || body.Error.Code != code {
		t.Fatalf("error code differs from %q", code)
	}
}

func accountsPostgresProfile(t *testing.T, r accountsPostgresResponse, kind string) accountsPostgresSession {
	t.Helper()
	var fields map[string]json.RawMessage
	var profile accountsPostgresSession
	if json.Unmarshal(r.body, &fields) != nil || json.Unmarshal(r.body, &profile) != nil {
		t.Fatal("invalid browser profile JSON")
	}
	want := []string{"kind", "session_id", "sub", "display_name", "expires_at"}
	if kind == "anonymous" {
		want = append(want, "meeting_id")
	}
	if len(fields) != len(want) {
		t.Fatal("browser profile leaks or omits fields")
	}
	for _, key := range want {
		if _, ok := fields[key]; !ok {
			t.Fatalf("browser profile omits %s", key)
		}
	}
	if profile.Kind != kind || !strings.HasPrefix(profile.SessionID, "ses_") || profile.Sub == "" || profile.DisplayName == "" || profile.ExpiresAt.IsZero() || !bytes.HasSuffix(fields["expires_at"], []byte(`Z"`)) {
		t.Fatal("invalid browser profile contract")
	}
	return profile
}

func (h *accountsPostgres) email() string {
	email := "anna+" + strings.ToLower(rand.Text()) + "@example.test"
	h.emails = append(h.emails, email)
	return email
}

func (h *accountsPostgres) title() string {
	title := "Account integration " + rand.Text()
	h.titles = append(h.titles, title)
	return title
}

func (h *accountsPostgres) register(client *http.Client, email, name string) accountsPostgresSession {
	h.t.Helper()
	r := h.request(client, h.first, "POST", "/v1/auth/register", accountsPostgresJSON(h.t, map[string]string{"email": email, "password": "integration password 123", "display_name": name}), "")
	accountsPostgresStatus(h.t, r, 201)
	return accountsPostgresProfile(h.t, r, "account")
}

func (h *accountsPostgres) prepare(client *http.Client) string {
	h.t.Helper()
	r := h.request(client, h.first, "POST", "/v1/auth/prepare-anonymous", `{}`, "")
	accountsPostgresStatus(h.t, r, 200)
	if len(r.cookies) > 1 {
		h.t.Fatal("preparation issued unexpected cookies")
	}
	for _, cookie := range r.cookies {
		if cookie.Name != "vks_owner_local" || cookie.Path != "/v1/" || cookie.Secure || !cookie.HttpOnly || cookie.SameSite != http.SameSiteStrictMode || cookie.Domain != "" || cookie.MaxAge <= 0 || cookie.MaxAge > 28*60*60 || cookie.Expires.IsZero() {
			h.t.Fatal("local owner cookie attributes differ from the contract")
		}
	}
	var body struct {
		SessionID string `json:"session_id"`
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(r.body, &body) != nil || json.Unmarshal(r.body, &fields) != nil || len(fields) != 1 || !strings.HasPrefix(body.SessionID, "ses_") {
		h.t.Fatal("invalid preparation response")
	}
	h.sessions = append(h.sessions, body.SessionID)
	return body.SessionID
}

func (h *accountsPostgres) anonymous(client *http.Client, selector, title string) accountsPostgresResponse {
	return h.request(client, h.first, "POST", "/v1/anonymous-meetings", accountsPostgresJSON(h.t, map[string]string{"display_name": " Анна ", "title": title}), selector)
}

func (h *accountsPostgres) meeting(client *http.Client, s *httptest.Server, credential string) meeting {
	h.t.Helper()
	r := h.request(client, s, "POST", "/v1/meetings", accountsPostgresJSON(h.t, map[string]string{"title": h.title()}), credential)
	accountsPostgresStatus(h.t, r, 201)
	var m meeting
	if json.Unmarshal(r.body, &m) != nil || m.ID == "" || r.header.Get("Location") != "/v1/meetings/"+m.ID {
		h.t.Fatal("invalid meeting creation response")
	}
	h.ids = append(h.ids, m.ID)
	return m
}

func (h *accountsPostgres) bootstrap(client *http.Client, s *httptest.Server) (bool, *accountsPostgresSession, *accountsPostgresSession) {
	h.t.Helper()
	r := h.request(client, s, "POST", "/v1/auth/session", `{}`, "")
	accountsPostgresStatus(h.t, r, 200)
	var body struct {
		Allow     bool                     `json:"allow_anonymous_meetings"`
		Account   *accountsPostgresSession `json:"account"`
		Anonymous *accountsPostgresSession `json:"anonymous"`
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(r.body, &body) != nil || json.Unmarshal(r.body, &fields) != nil || len(fields) != 3 {
		h.t.Fatal("invalid bootstrap response")
	}
	return body.Allow, body.Account, body.Anonymous
}

func accountsPostgresCookie(t *testing.T, client *http.Client, s *httptest.Server, name string) *http.Cookie {
	t.Helper()
	u, err := url.Parse(s.URL + "/v1/auth/session")
	if err != nil {
		t.Fatal(err)
	}
	for _, cookie := range client.Jar.Cookies(u) {
		if cookie.Name == name {
			return cookie
		}
	}
	t.Fatalf("missing cookie %s", name)
	return nil
}

func (h *accountsPostgres) dial(client *http.Client, s *httptest.Server, frame any) *websocket.Conn {
	h.t.Helper()
	u, err := url.Parse(s.URL + "/v1/lobby")
	if err != nil {
		h.t.Fatal(err)
	}
	header := http.Header{"Origin": []string{s.URL}}
	request := &http.Request{Header: header}
	for _, cookie := range client.Jar.Cookies(u) {
		request.AddCookie(cookie)
	}
	conn, response, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(s.URL, "http")+"/v1/lobby", header)
	if err != nil {
		if response != nil {
			response.Body.Close()
		}
		h.t.Fatal("opening lobby socket:", err)
	}
	h.t.Cleanup(func() { conn.Close() })
	if err := conn.WriteJSON(frame); err != nil {
		h.t.Fatal("sending lobby authentication:", err)
	}
	return conn
}

func TestAccountsPostgresRegistrationLoginAndStorage(t *testing.T) {
	h := newAccountsPostgres(t, true)
	browser := accountsPostgresClient(t, h.first)
	email := h.email()
	before := time.Now()
	registered := h.register(browser, " "+strings.ToUpper(email)+" ", " Анна ")
	if registered.DisplayName != "Анна" || !strings.HasPrefix(registered.Sub, "acct_") || registered.ExpiresAt.Before(before.Add(7*24*time.Hour-time.Second)) || registered.ExpiresAt.After(time.Now().Add(7*24*time.Hour+time.Second)) {
		t.Fatal("registration did not normalize identity or issue a seven-day session")
	}
	var storedEmail string
	var salt, hash, secretHash []byte
	var expiry time.Time
	if err := h.admin.QueryRow(h.ctx, `SELECT a.email,a.password_salt,a.password_hash,s.secret_hash,s.expires_at FROM accounts a JOIN web_sessions s ON s.account_id=a.user_id WHERE a.user_id=$1 AND s.session_id=$2`, registered.Sub, registered.SessionID).Scan(&storedEmail, &salt, &hash, &secretHash, &expiry); err != nil {
		t.Fatal("reading persisted credentials:", err)
	}
	if storedEmail != email || len(salt) != 16 || len(hash) != 32 || !expiry.Equal(registered.ExpiresAt) || bytes.Contains(hash, []byte("integration password 123")) {
		t.Fatal("invalid persisted account credentials")
	}
	cookie := accountsPostgresCookie(t, browser, h.first, "vks_account_local")
	secret, err := base64.RawURLEncoding.Strict().DecodeString(cookie.Value)
	if err != nil || len(secret) != 32 || cookie.Value == registered.SessionID {
		t.Fatal("session cookie is not an independent 32-byte secret")
	}
	digest := sha256.Sum256(secret)
	if !bytes.Equal(secretHash, digest[:]) || bytes.Equal(secretHash, secret) {
		t.Fatal("database does not store only the session secret hash")
	}
	// Restore and read through another API instance without sliding the expiry.
	_, restored, anonymous := h.bootstrap(browser, h.second)
	if restored == nil || *restored != registered || anonymous != nil {
		t.Fatal("bootstrap did not restore the registered account exactly")
	}
	accountsPostgresStatus(t, h.request(browser, h.second, "GET", "/v1/meetings", "", registered.SessionID), 200)
	var after time.Time
	if err := h.admin.QueryRow(h.ctx, `SELECT expires_at FROM web_sessions WHERE session_id=$1`, registered.SessionID).Scan(&after); err != nil || !after.Equal(expiry) {
		t.Fatal("session expiry slid during use")
	}
	device := accountsPostgresClient(t, h.second)
	login := h.request(device, h.second, "POST", "/v1/auth/login", accountsPostgresJSON(t, map[string]string{"email": email, "password": "integration password 123"}), "")
	accountsPostgresStatus(t, login, 200)
	loggedIn := accountsPostgresProfile(t, login, "account")
	if loggedIn.Sub != registered.Sub || loggedIn.SessionID == registered.SessionID || loggedIn.DisplayName != "Анна" {
		t.Fatal("login did not preserve the account or issue an independent session")
	}
	if len(login.cookies) != 1 {
		t.Fatal("login did not issue exactly one account cookie")
	}
	issued := login.cookies[0]
	if issued.Name != "vks_account_local" || issued.Path != "/v1/" || issued.Secure || !issued.HttpOnly || issued.SameSite != http.SameSiteStrictMode || issued.Domain != "" || issued.MaxAge <= 0 || issued.MaxAge > 7*24*60*60 || issued.Expires.IsZero() {
		t.Fatal("local account cookie attributes differ from the contract")
	}
	second := h.register(accountsPostgresClient(t, h.first), h.email(), "Другой")
	var secondSalt, secondHash []byte
	if err := h.admin.QueryRow(h.ctx, `SELECT password_salt,password_hash FROM accounts WHERE user_id=$1`, second.Sub).Scan(&secondSalt, &secondHash); err != nil || bytes.Equal(salt, secondSalt) || bytes.Equal(hash, secondHash) {
		t.Fatal("equal passwords did not receive independent salts and hashes")
	}
	var failures [2]accountsPostgresResponse
	for i, input := range []map[string]string{{"email": email, "password": "incorrect password 123"}, {"email": "absent+" + rand.Text() + "@example.test", "password": "incorrect password 123"}} {
		failures[i] = h.request(browser, h.first, "POST", "/v1/auth/login", accountsPostgresJSON(t, input), "")
		accountsPostgresCode(t, failures[i], 401, "invalid_credentials")
		if len(failures[i].cookies) != 0 {
			t.Fatal("failed login changed the browser cookie")
		}
	}
	var firstError, secondError map[string]json.RawMessage
	_ = json.Unmarshal(failures[0].body, &firstError)
	_ = json.Unmarshal(failures[1].body, &secondError)
	if !bytes.Equal(firstError["error"], secondError["error"]) {
		t.Fatal("unknown account and wrong password have distinguishable error details")
	}
}

func TestAccountsPostgresCanonicalRegistrationRace(t *testing.T) {
	h := newAccountsPostgres(t, false)
	email := h.email()
	clients := []*http.Client{accountsPostgresClient(t, h.first), accountsPostgresClient(t, h.second)}
	servers := []*httptest.Server{h.first, h.second}
	results := make(chan accountsPostgresResponse, 2)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 2 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			address := email
			if i == 1 {
				address = " " + strings.ToUpper(address) + " "
			}
			results <- h.request(clients[i], servers[i], "POST", "/v1/auth/register", accountsPostgresJSON(t, map[string]string{"email": address, "password": "integration password 123", "display_name": "Анна"}), "")
		}(i)
	}
	close(start)
	wg.Wait()
	close(results)
	counts := map[int]int{}
	for r := range results {
		counts[r.status]++
		switch r.status {
		case 201:
			accountsPostgresProfile(t, r, "account")
		case 409:
			accountsPostgresCode(t, r, 409, "email_unavailable")
			if len(r.cookies) != 0 {
				t.Fatal("registration loser received a cookie")
			}
		default:
			t.Fatalf("registration race returned HTTP %d", r.status)
		}
	}
	if counts[201] != 1 || counts[409] != 1 {
		t.Fatal("canonical registration race did not have one winner")
	}
	var accounts, sessions int
	if err := h.admin.QueryRow(h.ctx, `SELECT count(DISTINCT a.user_id),count(s.session_id) FROM accounts a LEFT JOIN web_sessions s ON s.account_id=a.user_id WHERE a.email=$1`, email).Scan(&accounts, &sessions); err != nil || accounts != 1 || sessions != 1 {
		t.Fatal("registration race did not atomically persist one account and one session")
	}
}
