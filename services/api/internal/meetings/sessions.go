package meetings

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"dipl/api/internal/identifier"
	"github.com/jackc/pgx/v5"
)

const sessionHeader = "X-VKS-Session"

type browserSession struct {
	Kind        string    `json:"kind"`
	SessionID   string    `json:"session_id"`
	Sub         string    `json:"sub"`
	DisplayName string    `json:"display_name"`
	ExpiresAt   time.Time `json:"expires_at"`
	MeetingID   string    `json:"meeting_id,omitempty"`
}

type browserOperation func(http.ResponseWriter, *http.Request, json.RawMessage) error

func browserPost(next browserOperation) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		if !lobbyOrigin(r) {
			writeError(w, forbidden)
			return
		}
		var raw json.RawMessage
		if r.URL.RawQuery != "" || r.URL.ForceQuery || len(r.Header.Values("Content-Type")) != 1 || r.Header.Get("Content-Type") == "" ||
			decodeJSON(w, r, &raw) != nil || !utf8.Valid(raw) {
			writeError(w, invalidRequest)
			return
		}
		if err := next(w, r.WithContext(ctx), raw); err != nil {
			writeError(w, err)
		}
	}
}

// The TLS terminator preserves Host; never infer origin from forwarded headers.
// Same-origin GET normally omits Origin, even for an authenticated request.
func sessionCookie(r *http.Request, role string) *http.Cookie {
	c := &http.Cookie{Name: "__Host-vks_" + role, Path: "/", Secure: true, HttpOnly: true, SameSite: http.SameSiteStrictMode}
	origin := r.Header.Get("Origin")
	if r.TLS == nil && loopbackHost((&url.URL{Host: r.Host}).Hostname()) &&
		(strings.HasPrefix(origin, "http://") || origin == "" && len(r.CookiesNamed(c.Name)) == 0) {
		c.Name, c.Path, c.Secure = "vks_"+role+"_local", "/v1/", false
	}
	return c
}

func newSecret(cookie *http.Cookie) []byte {
	var secret [32]byte
	rand.Read(secret[:])
	cookie.Value = base64.RawURLEncoding.EncodeToString(secret[:])
	hash := sha256.Sum256(secret[:])
	return hash[:]
}

func cookieHash(r *http.Request, role string) ([]byte, error) {
	cookies := r.CookiesNamed(sessionCookie(r, role).Name)
	if len(cookies) > 1 {
		return nil, unauthenticated
	}
	if len(cookies) == 0 || len(cookies[0].Value) != base64.RawURLEncoding.EncodedLen(32) {
		return nil, nil
	}
	secret, err := base64.RawURLEncoding.Strict().DecodeString(cookies[0].Value)
	if err != nil || len(secret) != 32 {
		return nil, nil
	}
	hash := sha256.Sum256(secret)
	return hash[:], nil
}

func selectedID(r *http.Request) (string, error) {
	ids := r.Header.Values(sessionHeader)
	if len(ids) != 1 || !identifier.Valid(ids[0]) || len(r.Header.Values("Authorization")) != 0 {
		return "", unauthenticated
	}
	return ids[0], nil
}

func (h *handler) authorize(r *http.Request) (Principal, error) {
	if len(r.Header.Values(sessionHeader)) == 0 {
		p, err := h.authenticate(r)
		if err != nil {
			return Principal{}, unauthenticated
		}
		return p, nil
	}
	id, err := selectedID(r)
	if err != nil {
		return Principal{}, err
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead && !lobbyOrigin(r) {
		return Principal{}, forbidden
	}
	p, _, err := resolveSession(r.Context(), h.db, r, id)
	return p, err
}

// A selector alone never authorizes a request. Match the secret to the right
// kind in SQL, so swapping cookies cannot turn a guest or draft into an owner.
const sessionQuery = `SELECT s.session_id, COALESCE(a.user_id,m.owner_user_id),
	COALESCE(a.display_name,s.display_name), COALESCE(s.meeting_id,''), s.expires_at
	FROM web_sessions s LEFT JOIN accounts a ON a.user_id=s.account_id
	LEFT JOIN meetings m ON m.meeting_id=s.meeting_id AND m.owner_kind='anonymous'
	WHERE s.expires_at > statement_timestamp() AND
	((s.secret_hash=$1 AND a.user_id IS NOT NULL) OR (s.secret_hash=$2 AND m.meeting_id IS NOT NULL))`

func readSession(row pgx.Row) (*browserSession, error) {
	var s browserSession
	err := row.Scan(&s.SessionID, &s.Sub, &s.DisplayName, &s.MeetingID, &s.ExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	s.ExpiresAt = s.ExpiresAt.UTC()
	s.Kind = "account"
	if s.MeetingID != "" {
		s.Kind = "anonymous"
	}
	return &s, nil
}

func resolveSession(ctx context.Context, db rowQuerier, r *http.Request, id string) (Principal, time.Time, error) {
	account, err := cookieHash(r, "account")
	owner, ownerErr := cookieHash(r, "owner")
	if err != nil || ownerErr != nil || account == nil && owner == nil || !identifier.Valid(id) {
		return Principal{}, time.Time{}, unauthenticated
	}
	s, err := readSession(db.QueryRow(ctx, sessionQuery+` AND s.session_id=$3`, account, owner, id))
	if err != nil {
		return Principal{}, time.Time{}, unavailable
	}
	if s == nil {
		return Principal{}, time.Time{}, unauthenticated
	}
	return Principal{UserID: s.Sub, SessionKind: s.Kind, MeetingID: s.MeetingID, DisplayName: s.DisplayName}, s.ExpiresAt, nil
}

func (h *handler) session(w http.ResponseWriter, r *http.Request, raw json.RawMessage) error {
	if !permissionObject(raw, nil) {
		return invalidRequest
	}
	var info struct {
		AllowAnonymous bool            `json:"allow_anonymous_meetings"`
		Account        *browserSession `json:"account"`
		Anonymous      *browserSession `json:"anonymous"`
	}
	info.AllowAnonymous = h.allowAnonymous
	account, err := cookieHash(r, "account")
	if err != nil {
		return err
	}
	owner, err := cookieHash(r, "owner")
	if err != nil {
		return err
	}
	if account != nil {
		info.Account, err = readSession(h.db.QueryRow(r.Context(), sessionQuery, account, nil))
		if err != nil {
			return err
		}
	}
	if owner != nil {
		info.Anonymous, err = readSession(h.db.QueryRow(r.Context(), sessionQuery+` AND m.meeting_state IN ('scheduled','live')`, nil, owner))
		if err != nil {
			return err
		}
	}
	writeJSON(w, http.StatusOK, info)
	return nil
}

func revokeSession(ctx context.Context, tx pgx.Tx, id string) error {
	_, err := tx.Exec(ctx, `DELETE FROM web_sessions WHERE session_id=$1
		RETURNING pg_notify('vks_lobby','revoked:'||session_id)`, id)
	return err
}

func revokeAccount(ctx context.Context, tx pgx.Tx, hash []byte, id string) error {
	if hash == nil {
		return nil
	}
	var current string
	err := tx.QueryRow(ctx, `SELECT session_id FROM web_sessions WHERE secret_hash=$1
		AND account_id IS NOT NULL AND expires_at>statement_timestamp() FOR UPDATE`, hash).Scan(&current)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if id != "" && current != id {
		return unauthenticated
	}
	return revokeSession(ctx, tx, current)
}

func (h *handler) logout(w http.ResponseWriter, r *http.Request, raw json.RawMessage) error {
	if !permissionObject(raw, nil) {
		return invalidRequest
	}
	hash, err := cookieHash(r, "account")
	if err != nil {
		return err
	}
	if hash == nil && len(r.Header.Values(sessionHeader)) == 0 && len(r.Header.Values("Authorization")) == 0 {
		w.WriteHeader(http.StatusNoContent)
		return nil
	}
	id, err := selectedID(r)
	if err != nil {
		return err
	}
	if hash != nil {
		err = pgx.BeginTxFunc(r.Context(), h.db, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
			return revokeAccount(r.Context(), tx, hash, id)
		})
		if err != nil {
			return err
		}
	}
	cookie := sessionCookie(r, "account")
	cookie.MaxAge, cookie.Expires = -1, time.Unix(1, 0).UTC()
	http.SetCookie(w, cookie)
	w.WriteHeader(http.StatusNoContent)
	return nil
}
