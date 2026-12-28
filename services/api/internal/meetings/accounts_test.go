package meetings

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestAccountAddress(t *testing.T) {
	long := strings.Repeat("a", 63)
	max := long + "a@" + long + "." + long + "." + strings.Repeat("a", 61)
	for input, want := range map[string]string{" Anna+1@Example.test ": "anna+1@example.test", "A.B@a-b.test": "a.b@a-b.test", max: max} {
		if result, err := normalizeEmail(input); err != nil || result != want {
			t.Errorf("valid address rejected or changed: %q", input)
		}
	}
	for _, input := range []string{"", "@mail.test", "a@host", "a@.test", "a@test.", "a@a..test", "a@-a.test", "a@a-.test", "a@b_.test", "a b@a.test", "имя@a.test", "user@домен.test", "a@[127.0.0.1]", "a@a.test (note)", "A <a@a.test>", `"a"@a.test`, "a..b@a.test", "a@a.test,b@a.test", long + "aa@a.test", "a@" + long + "a.test", max + "x"} {
		if _, err := normalizeEmail(input); err == nil {
			t.Errorf("accepted %q", input)
		}
	}
}

func browserRequestForTest(path, body string) *http.Request {
	r := httptest.NewRequest("POST", "http://127.0.0.1:8080/v1/"+path, strings.NewReader(body))
	r.Header.Set("Origin", "http://127.0.0.1:8080")
	r.Header.Set("Content-Type", "application/json")
	return r
}

func TestAccountRequestValidation(t *testing.T) {
	h := New(nil, nil, nil, nil, true)
	for _, body := range []string{`null`, `[]`, `{}`, `{"email":"a@b.test","password":null}`, `{"email":"a@b.test","password":"123456789012","organizer":true}`, `{"email":"a@b.test","email":"a@b.test","password":"123456789012"}`, `{"Email":"a@b.test","password":"123456789012"}`, `{"email":"a@b.test","password":"123456789012"}{}`, `{"email":"a@b.test","password":"123456789012` + "\xff" + `"}`, strings.Repeat(" ", 8192) + `{}`} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, browserRequestForTest("auth/login", body))
		if w.Code != 400 || !strings.Contains(w.Body.String(), "invalid_request") || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("invalid body: status %d", w.Code)
		}
	}
}

func browserTestTx(t *testing.T) pgx.Tx {
	t.Helper()
	url := os.Getenv("TEST_PERMISSION_DATABASE_URL")
	if url == "" {
		t.Skip("requires explicitly supplied disposable migrated PostgreSQL")
	}
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tx.Rollback(context.Background()) })
	if _, err = tx.Exec(ctx, `SET LOCAL ROLE api`); err != nil {
		t.Fatal(err)
	}
	return tx
}

func TestPasswordBoundariesPostgres(t *testing.T) {
	tx := browserTestTx(t)
	h := &handler{db: admissionPostgresDB{tx}, hashSlots: make(chan struct{}, 2)}
	for _, size := range []int{11, 12, 128, 129} {
		email := rand.Text() + "@example.test"
		password := " " + strings.Repeat("я", size-2) + " "
		call := func(register bool, password string) int {
			body := map[string]string{"email": email, "password": password}
			if register {
				body["display_name"] = "Анна"
			}
			raw, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			w := httptest.NewRecorder()
			browserPost(h.account(register))(w, browserRequestForTest("auth/", string(raw)))
			return w.Code
		}
		want := 201
		if size < 12 || size > 128 {
			want = 400
		}
		if status := call(true, password); status != want {
			t.Fatalf("length=%d register status=%d", size, status)
		}
		if want == 201 && call(false, password) != 200 {
			t.Fatalf("length=%d login failed", size)
		}
		if size == 128 && call(false, strings.TrimSpace(password)) != 401 {
			t.Fatal("password was trimmed")
		}
	}
}
