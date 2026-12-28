package meetings

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"net/mail"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"golang.org/x/crypto/argon2"
)

var (
	emailUnavailable   = &failure{409, "email_unavailable", "Этот адрес недоступен для регистрации.", false}
	invalidCredentials = &failure{401, "invalid_credentials", "Неверная почта или пароль.", false}
)

func normalizeEmail(email string) (string, error) {
	email = strings.TrimSpace(email)
	if len(email) > 254 || strings.ContainsAny(email, `"()`) {
		return "", invalidRequest
	}
	for i := range len(email) {
		if email[i] <= ' ' || email[i] >= 127 {
			return "", invalidRequest
		}
	}
	addr, err := mail.ParseAddress(email)
	if err != nil || addr.Address != email {
		return "", invalidRequest
	}
	local, domain, ok := strings.Cut(email, "@")
	if !ok || len(local) < 1 || len(local) > 64 || !strings.Contains(domain, ".") {
		return "", invalidRequest
	}
	for label := range strings.SplitSeq(domain, ".") {
		if len(label) < 1 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return "", invalidRequest
		}
		for _, c := range label {
			if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-') {
				return "", invalidRequest
			}
		}
	}
	return strings.ToLower(email), nil
}

func (h *handler) passwordHash(password string, salt []byte) ([]byte, error) {
	select {
	case h.hashSlots <- struct{}{}:
		defer func() { <-h.hashSlots }()
	default:
		return nil, hashBusy
	}
	return argon2.IDKey([]byte(password), salt, 3, 64*1024, 1, 32), nil
}

func (h *handler) account(register bool) browserOperation {
	return func(w http.ResponseWriter, r *http.Request, raw json.RawMessage) error {
		var email, password, name string
		fields := map[string]any{"email": &email, "password": &password}
		if register {
			fields["display_name"] = &name
		}
		if !permissionObject(raw, fields) {
			return invalidRequest
		}
		if n := utf8.RuneCountInString(password); n < 12 || n > 128 {
			return invalidRequest
		}
		email, err := normalizeEmail(email)
		if err != nil {
			return err
		}
		if register {
			name, err = NormalizeDisplayName(name)
			if err != nil {
				return err
			}
		}
		previous, err := cookieHash(r, "account")
		if err != nil {
			return err
		}
		ctx := r.Context()
		var user string
		var salt, expected []byte
		if register {
			if err := takeLimit(ctx, h.db, "register", []byte{}, 20); err != nil {
				return err
			}
			salt = make([]byte, 16)
			rand.Read(salt)
		} else {
			if err := takeLimit(ctx, h.db, "login", []byte{}, 120); err != nil {
				return err
			}
			subject := sha256.Sum256([]byte(email))
			if err := takeLimit(ctx, h.db, "login_email", subject[:], 10); err != nil {
				return err
			}
			err = h.db.QueryRow(ctx, `SELECT user_id,display_name,password_salt,password_hash FROM accounts WHERE email=$1`, email).Scan(&user, &name, &salt, &expected)
			if errors.Is(err, pgx.ErrNoRows) {
				salt, expected = make([]byte, 16), make([]byte, 32)
			} else if err != nil {
				return err
			}
		}
		// No connection or SQL locks are held while Argon2 runs.
		hash, err := h.passwordHash(password, salt)
		if err != nil {
			return err
		}
		if !register && (subtle.ConstantTimeCompare(hash, expected) != 1 || user == "") {
			return invalidCredentials
		}

		cookie := sessionCookie(r, "account")
		s := browserSession{Kind: "account", SessionID: "ses_" + rand.Text(), Sub: user, DisplayName: name}
		err = pgx.BeginTxFunc(ctx, h.db, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
			if register {
				err := tx.QueryRow(ctx, `INSERT INTO accounts(user_id,email,display_name,password_salt,password_hash)
					VALUES ($1,$2,$3,$4,$5) ON CONFLICT(email) DO NOTHING RETURNING user_id`, "acct_"+rand.Text(), email, name, salt, hash).Scan(&s.Sub)
				if errors.Is(err, pgx.ErrNoRows) {
					return emailUnavailable
				}
				if err != nil {
					return err
				}
			}
			if err := revokeAccount(ctx, tx, previous, ""); err != nil {
				return err
			}
			return tx.QueryRow(ctx, `INSERT INTO web_sessions(session_id,secret_hash,account_id,expires_at)
				VALUES ($1,$2,$3,statement_timestamp()+interval '168 hours') RETURNING expires_at`, s.SessionID, newSecret(cookie), s.Sub).Scan(&s.ExpiresAt)
		})
		if err != nil {
			return err
		}
		s.ExpiresAt = s.ExpiresAt.UTC()
		cookie.MaxAge, cookie.Expires = 7*24*3600, s.ExpiresAt
		http.SetCookie(w, cookie)
		status := http.StatusOK
		if register {
			status = http.StatusCreated
		}
		writeJSON(w, status, s)
		return nil
	}
}
