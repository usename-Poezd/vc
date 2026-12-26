package recording

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

type desired struct {
	Meeting   string
	Node      string
	Recording string
	Scenario  string

	Phase    string
	State    string
	Started  time.Time
	Ended    *time.Time
	Observed *time.Time
}

type database interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error)
}

type sqlStore struct{ db database }

func (s sqlStore) pending(ctx context.Context) ([]desired, error) {
	rows, err := s.db.Query(ctx, `SELECT meeting_id, recording_node_id, recording_id::text,
		scenario, meeting_state, recording_state, started_at, ended_at, recording_observed_at
		FROM meetings WHERE recording_id IS NOT NULL AND meeting_state IN ('live', 'ended')
		AND recording_state IN ('pending', 'recording', 'finalizing') ORDER BY meeting_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []desired
	for rows.Next() {
		var d desired
		if err := rows.Scan(&d.Meeting, &d.Node, &d.Recording, &d.Scenario, &d.Phase, &d.State,
			&d.Started, &d.Ended, &d.Observed); err != nil {
			return nil, err
		}

		result = append(result, d)
	}

	return result, rows.Err()
}

// Потеря промежуточного статуса не мешает принять финальный. Откат фазы запрещён.
func applicable(d desired, s status, now time.Time) bool {
	observed, ok := timestamp(s.Observed)
	if !ok || observed.After(now) || now.Sub(observed) >= freshness || observed.Before(d.Started) ||
		d.Meeting != s.Meeting || d.Node != s.Node || d.Recording != s.Recording ||
		d.State == "recorded" || d.State == "processing" || d.State == "ready" || d.State == "failed" ||
		(d.Observed != nil && !observed.After(*d.Observed)) {
		return false
	}

	switch d.Phase {
	case "live":
		return (s.State == "recording" || s.State == "failed") && d.State != "finalizing"
	case "ended":
		return d.Ended != nil && !observed.Before(*d.Ended) &&
			(s.State == "finalizing" || s.State == "recorded" || s.State == "failed")
	default:
		return false
	}
}

func rollback(ctx context.Context, tx pgx.Tx) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()

	_ = tx.Rollback(cleanup)
}

// Блокировка строки сериализует статусы с end и с обработчиками других экземпляров API.
// verify читает конкретную запись MEETINGS по PubAck, но не трогает durable api.
func (s sqlStore) apply(ctx context.Context, update status, now time.Time, verify func(context.Context, desired) error) error {
	tx, err := s.db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer rollback(ctx, tx)

	var d desired
	err = tx.QueryRow(ctx, `SELECT meeting_id, recording_node_id, recording_id::text,
		scenario, meeting_state, recording_state, started_at, ended_at, recording_observed_at
		FROM meetings WHERE meeting_id = $1 AND recording_id IS NOT NULL FOR UPDATE`, update.Meeting).
		Scan(&d.Meeting, &d.Node, &d.Recording, &d.Scenario, &d.Phase, &d.State, &d.Started, &d.Ended, &d.Observed)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	// Повтор Core-подтверждения нужен при пропаже предыдущего, а не для
	// ежесекундной перезаписи неизменной строки в PostgreSQL.
	if d.State == update.State || !applicable(d, update, now) {
		return nil
	}

	if update.State == "recorded" {
		if err := verify(ctx, d); err != nil {
			return err
		}

		// Общая дедупликация с будущим durable api; событие и проекция атомарны.
		if _, err := tx.Exec(ctx, `INSERT INTO processed_events (event_id) VALUES ($1::uuid)
			ON CONFLICT (event_id) DO NOTHING`, update.Recording); err != nil {
			return err
		}
	}

	observed, _ := timestamp(update.Observed)
	_, err = tx.Exec(ctx, `UPDATE meetings SET recording_state = $2, recording_observed_at = $3,
		manifest_key = CASE WHEN $2 = 'recorded' THEN 'recordings/' || meeting_id || '/manifest.json'
			ELSE manifest_key END WHERE meeting_id = $1`, update.Meeting, update.State, observed)
	if err != nil {
		return err
	}

	return tx.Commit(ctx)
}
