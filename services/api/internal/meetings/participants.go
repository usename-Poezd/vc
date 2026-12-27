package meetings

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"dipl/api/internal/identifier"

	"github.com/jackc/pgx/v5"
)

func (h *handler) join(w http.ResponseWriter, r *http.Request, p Principal) error {
	var input *struct{}
	if err := decodeJSON(w, r, &input); err != nil {
		return err
	}
	if input == nil {
		return invalidRequest
	}

	var connection Connection
	_, err := h.locked(r.Context(), r.PathValue("meeting_id"), p, func(tx pgx.Tx, m *meeting) error {
		if m.States.Meeting != "live" {
			return invalidState
		}

		joinID := rand.Text()
		var err error
		// Выдача подключения остаётся под той же блокировкой, что и проверка состояния.
		connection, err = h.placement.Join(r.Context(), m.ID, p.UserID, joinID)
		if err != nil {
			return noCapacity
		}

		connection.ExpiresAt = connection.ExpiresAt.UTC()
		return insertParticipant(r.Context(), tx, m.ID, p.UserID, connection.NodeID, joinID, m.host(p))
	})
	if err != nil {
		return err
	}

	writeJSON(w, http.StatusOK, connection)
	return nil
}

type participantStatus struct {
	UserID     string `json:"user_id"`
	HandRaised bool   `json:"hand_raised"`
}

type raisedHand struct {
	UserID string `json:"user_id"`
}

type managedParticipant struct {
	UserID         string           `json:"user_id"`
	ParticipantSID string           `json:"participant_sid"`
	Permissions    MediaPermissions `json:"permissions"`
	Pending        bool             `json:"pending"`
}

type participation struct {
	IsHost       bool                  `json:"is_host"`
	Self         participantStatus     `json:"self"`
	RaisedHands  []raisedHand          `json:"raised_hands"`
	Participants *[]managedParticipant `json:"participants,omitempty"`
}

type participantReader interface {
	QueryRow(context.Context, string, ...any) pgx.Row
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func readParticipation(ctx context.Context, db participantReader, m meeting, p Principal) (participation, error) {
	result := participation{IsHost: m.host(p), Self: participantStatus{UserID: p.UserID}, RaisedHands: make([]raisedHand, 0)}
	err := db.QueryRow(ctx, `SELECT hand_raised FROM meeting_participants
		WHERE meeting_id = $1 AND user_id = $2 AND join_id IS NOT NULL`, m.ID, p.UserID).Scan(&result.Self.HandRaised)
	if errors.Is(err, pgx.ErrNoRows) {
		return participation{}, forbidden
	}
	if err != nil {
		return participation{}, err
	}
	rows, err := db.Query(ctx, `SELECT user_id FROM meeting_participants
		WHERE meeting_id = $1 AND hand_raised AND participant_sid IS NOT NULL
		AND last_seen_at > statement_timestamp() - interval '15 seconds' ORDER BY user_id`, m.ID)
	if err != nil {
		return participation{}, err
	}
	for rows.Next() {
		var hand raisedHand
		if err := rows.Scan(&hand.UserID); err != nil {
			rows.Close()
			return participation{}, err
		}
		result.RaisedHands = append(result.RaisedHands, hand)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return participation{}, err
	}
	if !result.IsHost {
		return result, nil
	}
	participants := make([]managedParticipant, 0)
	result.Participants = &participants
	rows, err = db.Query(ctx, `SELECT p.user_id, p.participant_sid,
		COALESCE(p.microphone,m.default_microphone), COALESCE(p.camera,m.default_camera),
		COALESCE(p.screen,m.default_screen), p.applied_revision < p.permission_revision
		FROM meeting_participants AS p JOIN meetings AS m USING (meeting_id)
		WHERE p.meeting_id = $1 AND p.user_id <> $2 AND p.participant_sid IS NOT NULL
		AND p.last_seen_at > statement_timestamp() - interval '15 seconds' ORDER BY p.user_id`, m.ID, p.UserID)
	if err != nil {
		return participation{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var participant managedParticipant
		if err := rows.Scan(&participant.UserID, &participant.ParticipantSID, &participant.Permissions.Microphone, &participant.Permissions.Camera, &participant.Permissions.Screen, &participant.Pending); err != nil {
			return participation{}, err
		}
		participants = append(participants, participant)
	}
	if err := rows.Err(); err != nil {
		return participation{}, err
	}
	return result, nil
}

func (h *handler) participation(w http.ResponseWriter, r *http.Request, p Principal) error {
	// Опрос не блокирует строку встречи и не задерживает join/end.
	// Даже если встреча завершится сразу после чтения, новый join заново
	// проверит её состояние под блокировкой перед выдачей JWT.
	m, err := h.load(r.Context(), h.db, r.PathValue("meeting_id"), p, false)
	if err != nil {
		return err
	}
	if m.States.Meeting != "live" {
		return invalidState
	}
	result, err := readParticipation(r.Context(), h.db, m, p)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, result)
	return nil
}

func (h *handler) hand(raised bool) operation {
	return func(w http.ResponseWriter, r *http.Request, p Principal) error {
		id := r.PathValue("meeting_id")
		_, err := h.locked(r.Context(), id, p, func(tx pgx.Tx, m *meeting) error {
			if m.States.Meeting != "live" {
				return invalidState
			}

			return updateParticipantHand(r.Context(), tx, id, p.UserID, raised)
		})
		if err != nil {
			return err
		}

		if !raised {
			w.WriteHeader(http.StatusNoContent)
			return nil
		}

		writeJSON(w, http.StatusOK, struct {
			MeetingID string `json:"meeting_id"`
			UserID    string `json:"user_id"`
			Raised    bool   `json:"raised"`
		}{id, p.UserID, true})
		return nil
	}
}

func (h *handler) setPermission(w http.ResponseWriter, r *http.Request, p Principal) error {
	var input struct {
		ParticipantSID string `json:"participant_sid"`
		Source         string `json:"source"`
		Allowed        bool   `json:"allowed"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	var raw json.RawMessage
	if err := decodeJSON(w, r, &raw); err != nil {
		return err
	}
	if !permissionObject(raw, map[string]any{"participant_sid": &input.ParticipantSID, "source": &input.Source, "allowed": &input.Allowed}) ||
		!ValidParticipantSID(input.ParticipantSID) || (input.Source != "microphone" && input.Source != "camera" && input.Source != "screen") {
		return invalidRequest
	}
	target := r.PathValue("user_id")
	if !identifier.Valid(target) {
		return invalidRequest
	}
	var snapshot PermissionSnapshot
	_, err := h.locked(r.Context(), r.PathValue("meeting_id"), p, func(tx pgx.Tx, m *meeting) error {
		if !m.host(p) || target == p.UserID {
			return forbidden
		}
		if m.States.Meeting != "live" {
			return invalidState
		}
		var node, join, sid *string
		var active bool
		err := tx.QueryRow(r.Context(), `SELECT last_joined_node_id, join_id, participant_sid,
			COALESCE(last_seen_at > statement_timestamp() - interval '15 seconds',false)
			FROM meeting_participants WHERE meeting_id = $1 AND user_id = $2 FOR UPDATE`, m.ID, target).
			Scan(&node, &join, &sid, &active)
		if errors.Is(err, pgx.ErrNoRows) {
			return notFound
		}
		if err != nil {
			return err
		}
		if node == nil || join == nil || sid == nil || *sid != input.ParticipantSID || !active {
			return invalidState
		}
		snapshot = PermissionSnapshot{Version: 1, NodeID: *node, MeetingID: m.ID, UserID: target, JoinID: *join, ParticipantSID: *sid}
		return tx.QueryRow(r.Context(), `UPDATE meeting_participants AS p SET
			microphone = CASE WHEN $3 = 'microphone' THEN $4 ELSE p.microphone END,
			camera = CASE WHEN $3 = 'camera' THEN $4 ELSE p.camera END,
			screen = CASE WHEN $3 = 'screen' THEN $4 ELSE p.screen END,
			permission_revision = p.permission_revision + CASE WHEN
				(CASE $3 WHEN 'microphone' THEN p.microphone WHEN 'camera' THEN p.camera ELSE p.screen END)
				IS DISTINCT FROM $4 THEN 1 ELSE 0 END
			FROM meetings AS m WHERE p.meeting_id = $1 AND p.user_id = $2 AND m.meeting_id = p.meeting_id
			RETURNING p.permission_revision, COALESCE(p.microphone,m.default_microphone),
			COALESCE(p.camera,m.default_camera), COALESCE(p.screen,m.default_screen)`,
			m.ID, target, input.Source, input.Allowed).Scan(&snapshot.Revision, &snapshot.Permissions.Microphone, &snapshot.Permissions.Camera, &snapshot.Permissions.Screen)
	})
	if err != nil {
		return err
	}
	snapshot.IssuedAt = time.Now().UTC()
	snapshot.ExpiresAt = snapshot.IssuedAt.Add(15 * time.Second)
	if err := h.placement.ApplyPermissions(r.Context(), snapshot); err != nil {
		writeJSON(w, http.StatusAccepted, struct {
			Pending bool `json:"pending"`
		}{true})
		return nil
	}
	var acknowledged bool
	err = h.db.QueryRow(r.Context(), `UPDATE meeting_participants SET applied_revision = $6
		WHERE meeting_id = $1 AND user_id = $2 AND last_joined_node_id = $3
		AND join_id = $4 AND participant_sid = $5 AND permission_revision = $6
		RETURNING true`, snapshot.MeetingID, snapshot.UserID, snapshot.NodeID, snapshot.JoinID, snapshot.ParticipantSID, snapshot.Revision).Scan(&acknowledged)
	if errors.Is(err, pgx.ErrNoRows) {
		return invalidState
	}
	if err != nil {
		writeJSON(w, http.StatusAccepted, struct {
			Pending bool `json:"pending"`
		}{true})
		return nil
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}
