package meetings

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

const meetingColumns = `meeting_id, title, scenario, created_at, started_at, ended_at, duration_ms,
	meeting_state, recording_state, transcription_state, analysis_state, manifest_key, media_key, owner_user_id`

type rowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func scanMeeting(row pgx.Row) (meeting, error) {
	var m meeting
	err := row.Scan(&m.ID, &m.Title, &m.Scenario, &m.CreatedAt, &m.StartedAt, &m.EndedAt,
		&m.DurationMS, &m.States.Meeting, &m.States.Recording, &m.States.Transcription,
		&m.States.Analysis, &m.ManifestKey, &m.MediaKey, &m.owner)
	if err != nil {
		return meeting{}, err
	}

	m.CreatedAt = m.CreatedAt.UTC()
	if m.StartedAt != nil {
		*m.StartedAt = m.StartedAt.UTC()
	}
	if m.EndedAt != nil {
		*m.EndedAt = m.EndedAt.UTC()
	}

	return m, nil
}

func (h *handler) insertMeeting(ctx context.Context, title, scenario, owner string) (meeting, error) {
	return scanMeeting(h.db.QueryRow(ctx, `INSERT INTO meetings (meeting_id, title, scenario, owner_user_id)
		VALUES ($1, $2, $3, $4) RETURNING `+meetingColumns, "mtg_"+rand.Text(), title, scenario, owner))
}

// Дополнительная строка позволяет определить продолжение без отдельного запроса.
func (h *handler) listMeetings(ctx context.Context, p Principal, limit int, cursor *pageCursor) ([]meeting, error) {
	var beforeTime *time.Time
	var beforeID string
	if cursor != nil {
		beforeTime, beforeID = &cursor.CreatedAt, cursor.MeetingID
	}

	rows, err := h.db.Query(ctx, `SELECT `+meetingColumns+` FROM meetings
		WHERE owner_user_id IS NOT NULL AND (($1 AND owner_user_id = $2) OR meeting_id = $3)
		AND ($4::timestamptz IS NULL OR (created_at, meeting_id) < ($4, $5))
		ORDER BY created_at DESC, meeting_id DESC LIMIT $6`, p.Organizer, p.UserID, p.MeetingID, beforeTime, beforeID, limit+1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	items := make([]meeting, 0, limit+1)
	for rows.Next() {
		m, err := scanMeeting(rows)
		if err != nil {
			return nil, err
		}

		items = append(items, m)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return items, nil
}

func updateMeetingState(ctx context.Context, tx pgx.Tx, id, next string) (meeting, error) {
	return scanMeeting(tx.QueryRow(ctx, `UPDATE meetings SET meeting_state = $2,
				started_at = CASE WHEN $2 = 'live' THEN statement_timestamp() ELSE started_at END,
				ended_at = CASE WHEN $2 = 'ended' THEN GREATEST(statement_timestamp(), started_at) ELSE ended_at END,
				duration_ms = CASE WHEN $2 = 'ended' THEN GREATEST(0, floor(extract(epoch FROM
					(GREATEST(statement_timestamp(), started_at) - started_at)) * 1000))::bigint ELSE duration_ms END
				WHERE meeting_id = $1 RETURNING `+meetingColumns, id, next))
}

func participantCanPublish(ctx context.Context, tx pgx.Tx, meetingID, userID string) (bool, error) {
	var approved bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM meeting_participants
				WHERE meeting_id = $1 AND user_id = $2 AND can_publish)`, meetingID, userID).Scan(&approved)
	return approved, err
}

func insertParticipant(ctx context.Context, tx pgx.Tx, meetingID, userID string) error {
	_, err := tx.Exec(ctx, `INSERT INTO meeting_participants (meeting_id, user_id)
			VALUES ($1, $2) ON CONFLICT (meeting_id, user_id) DO NOTHING`, meetingID, userID)
	return err
}

func updateParticipantHand(ctx context.Context, tx pgx.Tx, meetingID, userID string, raised bool) error {
	result, err := tx.Exec(ctx, `UPDATE meeting_participants SET hand_raised = $3
				WHERE meeting_id = $1 AND user_id = $2`, meetingID, userID, raised)
	if err == nil && result.RowsAffected() == 0 {
		return forbidden
	}

	return err
}

func approveParticipant(ctx context.Context, tx pgx.Tx, meetingID, userID string) error {
	result, err := tx.Exec(ctx, `UPDATE meeting_participants SET can_publish = true, hand_raised = false
			WHERE meeting_id = $1 AND user_id = $2`, meetingID, userID)
	if err == nil && result.RowsAffected() == 0 {
		return notFound
	}

	return err
}

func (h *handler) load(ctx context.Context, db rowQuerier, id string, p Principal, lock bool) (meeting, error) {
	query := `SELECT ` + meetingColumns + ` FROM meetings WHERE meeting_id = $1`
	if lock {
		query += ` FOR UPDATE`
	}

	m, err := scanMeeting(db.QueryRow(ctx, query, id))
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && !m.readable(p)) {
		return meeting{}, notFound
	}

	return m, err
}

// Блокировка строки упорядочивает изменения и выдачу токенов между экземплярами API.
// Завершение встречи ждёт выдачи JWT; подключение после завершения не вызывает Placement.
func (h *handler) locked(ctx context.Context, id string, p Principal, apply func(pgx.Tx, *meeting) error) (meeting, error) {
	tx, err := h.db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return meeting{}, err
	}

	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()

		_ = tx.Rollback(cleanup)
	}()

	m, err := h.load(ctx, tx, id, p, true)
	if err != nil {
		return meeting{}, err
	}
	if err := apply(tx, &m); err != nil {
		return meeting{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return meeting{}, err
	}
	return m, nil
}
