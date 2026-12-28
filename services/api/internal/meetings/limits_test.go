package meetings

import (
	"crypto/rand"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHashSaturation(t *testing.T) {
	h := &handler{hashSlots: make(chan struct{}, 2)}
	h.hashSlots <- struct{}{}
	h.hashSlots <- struct{}{}
	_, err := h.passwordHash("", nil)
	w := httptest.NewRecorder()
	writeError(w, err)
	if w.Code != 429 || w.Header().Get("Retry-After") != "1" || !strings.Contains(w.Body.String(), `"code":"rate_limited"`) {
		t.Fatal("busy password slots did not return short backoff")
	}
}

func TestWebLimitsPostgres(t *testing.T) {
	tx := browserTestTx(t)
	ctx := t.Context()
	key := "test_" + rand.Text()
	subject := []byte(rand.Text())
	// The previous window is exhausted. Seed both possible current windows
	// with nine attempts to keep the boundary test deterministic at rollover.
	_, err := tx.Exec(ctx, `INSERT INTO web_limits(bucket,subject,window_start,used)
		SELECT $1,$2,date_trunc('minute',statement_timestamp())+n*interval '1 minute',CASE WHEN n<0 THEN 10 ELSE 9 END
		FROM generate_series(-1,1) n`, key, subject)
	if err != nil {
		t.Fatal(err)
	}
	if err := takeLimit(ctx, tx, key, subject, 10); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE web_limits SET used=10 WHERE bucket=$1 AND used=9`, key); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	writeError(w, takeLimit(ctx, tx, key, subject, 10))
	if w.Code != 429 || w.Header().Get("Retry-After") != "60" || !strings.Contains(w.Body.String(), `"retryable":true`) {
		t.Fatal("exhausted window did not request backoff")
	}
	if err := takeLimit(ctx, tx, key, []byte{}, 10); err != nil {
		t.Fatal("unrelated subject blocked")
	}
	if err := takeLimit(ctx, tx, key+"_other", subject, 10); err != nil {
		t.Fatal("unrelated bucket blocked")
	}
}
