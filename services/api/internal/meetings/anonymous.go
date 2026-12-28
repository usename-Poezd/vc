package meetings

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5"
)

var (
	anonymousDisabled = &failure{403, "anonymous_disabled", "Создание встреч без регистрации отключено.", false}
	anonymousExists   = &failure{409, "anonymous_exists", "В этом браузере уже есть незавершённая встреча.", false}
)

func (h *handler) anonymous(next browserOperation) browserOperation {
	return func(w http.ResponseWriter, r *http.Request, raw json.RawMessage) error {
		if !h.allowAnonymous {
			return anonymousDisabled
		}
		if len(r.Header.Values("Authorization")) != 0 {
			return forbidden
		}
		return next(w, r, raw)
	}
}

func (h *handler) prepareAnonymous(w http.ResponseWriter, r *http.Request, raw json.RawMessage) error {
	if !permissionObject(raw, nil) || len(r.Header.Values(sessionHeader)) != 0 {
		return invalidRequest
	}
	previous, err := cookieHash(r, "owner")
	if err != nil {
		return err
	}
	ctx := r.Context()
	if err := takeLimit(ctx, h.db, "prepare", []byte{}, 60); err != nil {
		return err
	}
	cookie := sessionCookie(r, "owner")
	var id string
	err = pgx.BeginTxFunc(ctx, h.db, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if previous != nil {
			var meetingID *string
			var valid bool
			err := tx.QueryRow(ctx, `SELECT session_id,meeting_id,expires_at>clock_timestamp() FROM web_sessions
				WHERE secret_hash=$1 AND account_id IS NULL FOR UPDATE`, previous).Scan(&id, &meetingID, &valid)
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			if err == nil {
				if meetingID != nil {
					var active bool
					if err := tx.QueryRow(ctx, `SELECT meeting_state IN ('scheduled','live') FROM meetings WHERE meeting_id=$1`, *meetingID).Scan(&active); err != nil {
						return err
					}
					if active {
						return anonymousExists
					}
				} else if valid {
					return nil // Neither the draft nor its cookie gets a sliding expiry.
				}
				if err := revokeSession(ctx, tx, id); err != nil {
					return err
				}
			}
		}
		id = "ses_" + rand.Text()
		return tx.QueryRow(ctx, `INSERT INTO web_sessions(session_id,secret_hash,expires_at)
			VALUES ($1,$2,statement_timestamp()+interval '10 minutes') RETURNING statement_timestamp()+interval '28 hours'`, id, newSecret(cookie)).Scan(&cookie.Expires)
	})
	if err != nil {
		return err
	}
	if cookie.Value != "" {
		cookie.MaxAge = 28 * 3600
		http.SetCookie(w, cookie)
	}
	writeJSON(w, http.StatusOK, struct {
		SessionID string `json:"session_id"`
	}{id})
	return nil
}

func (h *handler) createAnonymous(w http.ResponseWriter, r *http.Request, raw json.RawMessage) error {
	title, name, defaults, err := parseCreation(raw, true)
	if err != nil {
		return err
	}
	id, err := selectedID(r)
	if err != nil {
		return err
	}
	hash, err := cookieHash(r, "owner")
	if err != nil || hash == nil {
		return unauthenticated
	}
	ctx := r.Context()
	if err := takeLimit(ctx, h.db, "anonymous", []byte{}, 20); err != nil {
		return err
	}
	s := browserSession{Kind: "anonymous", SessionID: id, DisplayName: name}
	err = pgx.BeginTxFunc(ctx, h.db, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		var used bool
		err := tx.QueryRow(ctx, `SELECT meeting_id IS NOT NULL FROM web_sessions
			WHERE session_id=$1 AND secret_hash=$2 AND account_id IS NULL AND expires_at>clock_timestamp() FOR UPDATE`, id, hash).Scan(&used)
		if errors.Is(err, pgx.ErrNoRows) {
			return unauthenticated
		}
		if err != nil {
			return err
		}
		if used {
			return anonymousExists
		}
		if err := reserveAnonymous(ctx, tx); err != nil {
			return err
		}
		s.Sub = "anon_" + rand.Text()
		m, err := insertMeeting(ctx, tx, title, s.Sub, s.Kind, defaults)
		if err != nil {
			return err
		}
		s.MeetingID = m.ID
		err = tx.QueryRow(ctx, `UPDATE web_sessions SET meeting_id=$2,display_name=$3,
			expires_at=$4::timestamptz+interval '27 hours 30 minutes'
			WHERE session_id=$1 AND expires_at>clock_timestamp() RETURNING expires_at`, id, m.ID, name, m.CreatedAt).Scan(&s.ExpiresAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return unauthenticated
		}
		return err
	})
	if err != nil {
		return err
	}
	s.ExpiresAt = s.ExpiresAt.UTC()
	w.Header().Set("Location", "/v1/meetings/"+s.MeetingID)
	writeJSON(w, http.StatusCreated, s)
	return nil
}
