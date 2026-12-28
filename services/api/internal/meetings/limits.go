package meetings

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

var (
	rateLimited = &failure{429, "rate_limited", "Слишком много запросов. Повторите позже.", true}
	hashBusy    = &failure{429, rateLimited.code, rateLimited.message, true}
)

func takeLimit(ctx context.Context, db rowQuerier, bucket string, subject []byte, limit int) error {
	var used int
	err := db.QueryRow(ctx, `INSERT INTO web_limits(bucket,subject,window_start,used)
		VALUES ($1,$2,date_trunc('minute',statement_timestamp()),1)
		ON CONFLICT (bucket,subject,window_start) DO UPDATE SET used=web_limits.used+1
		WHERE web_limits.used < $3 RETURNING used`, bucket, subject, limit).Scan(&used)
	if errors.Is(err, pgx.ErrNoRows) {
		return rateLimited
	}
	return err
}

func reserveAnonymous(ctx context.Context, tx pgx.Tx) error {
	// ReadCommitted takes a fresh snapshot after the previous creator commits.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(9009,1)`); err != nil {
		return err
	}
	var full bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM meetings WHERE owner_kind='anonymous'
		AND meeting_state IN ('scheduled','live') OFFSET 19)`).Scan(&full); err != nil {
		return err
	}
	if full {
		return rateLimited
	}
	return nil
}
