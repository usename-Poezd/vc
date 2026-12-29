package meetings

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"dipl/api/internal/recording"

	"github.com/jackc/pgx/v5"
)

const meetingColumns = `meeting_id, title, default_microphone, default_camera, default_screen, created_at, started_at, ended_at, duration_ms,
	meeting_state, recording_state, transcription_state, analysis_state, manifest_key, media_key, owner_user_id, owner_kind,
	CASE WHEN owner_kind = 'anonymous' THEN
		CASE meeting_state
			WHEN 'scheduled' THEN clock_timestamp() >= created_at + interval '24 hours'
			WHEN 'live' THEN clock_timestamp() >= started_at + interval '3 hours'
			ELSE false END
		ELSE false END`

type rowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func scanMeeting(row pgx.Row) (meeting, error) {
	var m meeting
	err := row.Scan(&m.ID, &m.Title, &m.DefaultPermissions.Microphone, &m.DefaultPermissions.Camera, &m.DefaultPermissions.Screen, &m.CreatedAt, &m.StartedAt, &m.EndedAt,
		&m.DurationMS, &m.States.Meeting, &m.States.Recording, &m.States.Transcription,
		&m.States.Analysis, &m.ManifestKey, &m.MediaKey, &m.owner, &m.ownerKind, &m.expired)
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

func insertMeeting(ctx context.Context, db rowQuerier, title, owner, ownerKind string, defaults MediaPermissions) (meeting, error) {
	return scanMeeting(db.QueryRow(ctx, `INSERT INTO meetings (meeting_id, title, owner_user_id, default_microphone, default_camera, default_screen, owner_kind)
		VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING `+meetingColumns, "mtg_"+rand.Text(), title, owner,
		defaults.Microphone, defaults.Camera, defaults.Screen, ownerKind))
}

// Дополнительная строка позволяет определить продолжение без отдельного запроса.
func (h *handler) listMeetings(ctx context.Context, p Principal, limit int, cursor *pageCursor) ([]meeting, error) {
	var beforeTime *time.Time
	var beforeID string
	if cursor != nil {
		beforeTime, beforeID = &cursor.CreatedAt, cursor.MeetingID
	}

	rows, err := h.db.Query(ctx, `SELECT `+meetingColumns+` FROM meetings
		WHERE owner_user_id IS NOT NULL AND owner_user_id <> '' AND (
			($1 AND owner_user_id = $2 AND owner_kind = $7)
			OR ($8 AND owner_user_id = $2 AND owner_kind = $7 AND meeting_id = $3)
			OR ($7 = '' AND meeting_id = $3))
		AND ($4::timestamptz IS NULL OR (created_at, meeting_id) < ($4, $5))
		ORDER BY created_at DESC, meeting_id DESC LIMIT $6`, p.canCreate(), p.UserID, p.MeetingID, beforeTime, beforeID, limit+1,
		p.SessionKind, p.SessionKind == "anonymous" && !p.Organizer)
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

func updateMeetingState(ctx context.Context, tx pgx.Tx, id, next, root, recorder string) (meeting, error) {
	var recordingID *string
	if next == "live" && recorder != "" {
		id := recording.NewID()
		recordingID = &id
	}

	m, err := scanMeeting(tx.QueryRow(ctx, `UPDATE meetings SET meeting_state = $2,
				recording_id = CASE WHEN $2 = 'live' THEN $3::uuid ELSE recording_id END,
				root_node_id = CASE WHEN $2 = 'live' THEN $4 ELSE root_node_id END,
				recording_node_id = CASE WHEN $2 = 'live' THEN NULLIF($5,'') ELSE recording_node_id END,
				started_at = CASE WHEN $2 = 'live' THEN statement_timestamp() ELSE started_at END,
				ended_at = CASE WHEN $2 = 'ended' THEN GREATEST(statement_timestamp(), started_at) ELSE ended_at END,
				duration_ms = CASE WHEN $2 = 'ended' THEN GREATEST(0, floor(extract(epoch FROM
					(GREATEST(statement_timestamp(), started_at) - started_at)) * 1000))::bigint ELSE duration_ms END
				WHERE meeting_id = $1 AND ($2 <> 'live' OR owner_kind <> 'anonymous'
					OR (meeting_state = 'scheduled' AND clock_timestamp() < created_at + interval '24 hours'))
				RETURNING `+meetingColumns, id, next, recordingID, root, recorder))
	if err != nil {
		return meeting{}, err
	}
	if next == "live" {
		_, err = tx.Exec(ctx, `INSERT INTO meeting_lifecycle_deliveries (meeting_id, node_id)
			VALUES ($1, $2) ON CONFLICT DO NOTHING`, id, root)
	} else if next == "ended" {
		// Retain every destination, including replaced sessions and the Root.
		_, err = tx.Exec(ctx, `INSERT INTO meeting_lifecycle_deliveries (meeting_id, node_id)
			SELECT meeting_id, last_joined_node_id FROM meeting_participants
			WHERE meeting_id = $1 AND last_joined_node_id IS NOT NULL
			UNION SELECT meeting_id, node_id FROM meeting_media_sessions WHERE meeting_id=$1
			UNION SELECT meeting_id, root_node_id FROM meetings
			WHERE meeting_id = $1 AND root_node_id IS NOT NULL
			ON CONFLICT DO NOTHING`, id)
		if err == nil {
			_, err = tx.Exec(ctx, `UPDATE meeting_media_sessions SET status='revoked'
				WHERE meeting_id=$1 AND status<>'revoked'`, id)
		}
		if err == nil {
			_, err = tx.Exec(ctx, `UPDATE meeting_lifecycle_deliveries
				SET pending = true, next_attempt_at = statement_timestamp()
				WHERE meeting_id = $1`, id)
		}
	}
	return m, err
}

func insertParticipant(ctx context.Context, tx pgx.Tx, meetingID, userID, nodeID, joinID string, host bool, displayName string) error {
	_, err := tx.Exec(ctx, `WITH admission AS (
			INSERT INTO meeting_participants
				(meeting_id, user_id, last_joined_node_id, join_id, is_host, display_name)
			VALUES ($1, $2, $3, $4, $5, NULLIF($6,''))
			ON CONFLICT (meeting_id, user_id) DO UPDATE SET
				last_joined_node_id = EXCLUDED.last_joined_node_id,
				join_id = EXCLUDED.join_id, is_host = EXCLUDED.is_host,
				display_name = EXCLUDED.display_name
			RETURNING meeting_id, last_joined_node_id)
			INSERT INTO meeting_lifecycle_deliveries (meeting_id, node_id)
			SELECT meeting_id, last_joined_node_id FROM admission WHERE true ON CONFLICT DO NOTHING`,
		meetingID, userID, nodeID, joinID, host, displayName)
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
