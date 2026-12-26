package meetings

import (
	"context"
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5"
)

func (h *handler) join(w http.ResponseWriter, r *http.Request, p Principal) error {
	var input struct {
		Role string `json:"role"`
	}
	if err := decodeJSON(w, r, &input); err != nil {
		return err
	}
	if input.Role != "viewer" && input.Role != "speaker" {
		return invalidRequest
	}

	var connection Connection
	_, err := h.locked(r.Context(), r.PathValue("meeting_id"), p, func(tx pgx.Tx, m *meeting) error {
		if m.States.Meeting != "live" {
			return invalidState
		}

		speaker := input.Role == "speaker"
		if speaker && m.Mode != "conference" && !m.host(p) {
			approved, err := participantCanPublish(r.Context(), tx, m.ID, p.UserID)
			if err != nil {
				return err
			}
			if !approved {
				return forbidden
			}
		}

		var err error
		// Выдача подключения остаётся под той же блокировкой, что и проверка состояния.
		connection, err = h.placement.Join(r.Context(), m.ID, p.UserID, speaker, m.Mode)
		if err != nil {
			return noCapacity
		}

		connection.ExpiresAt = connection.ExpiresAt.UTC()
		return insertParticipant(r.Context(), tx, m.ID, p.UserID, connection.NodeID)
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
	CanPublish bool   `json:"can_publish"`
}

type pendingHand struct {
	UserID string `json:"user_id"`
}

type participation struct {
	IsHost       bool              `json:"is_host"`
	Self         participantStatus `json:"self"`
	PendingHands []pendingHand     `json:"pending_hands,omitempty"`
}

type participantReader interface {
	QueryRow(context.Context, string, ...any) pgx.Row
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

// Проверяем собственное участие до чтения списка. Приглашение без join не даёт
// права наблюдать руки; зритель никогда не запрашивает чужие строки из БД.
func readParticipation(ctx context.Context, db participantReader, m meeting, p Principal) (participation, error) {
	result := participation{IsHost: m.host(p), Self: participantStatus{UserID: p.UserID}}
	err := db.QueryRow(ctx, `SELECT hand_raised, can_publish FROM meeting_participants
		WHERE meeting_id = $1 AND user_id = $2`, m.ID, p.UserID).
		Scan(&result.Self.HandRaised, &result.Self.CanPublish)
	if errors.Is(err, pgx.ErrNoRows) {
		return participation{}, forbidden
	}
	if err != nil {
		return participation{}, err
	}
	if m.Mode == "conference" {
		result.Self.CanPublish = true
		return result, nil
	}
	if !result.IsHost {
		return result, nil
	}

	result.Self.CanPublish = true
	result.PendingHands = make([]pendingHand, 0)
	rows, err := db.Query(ctx, `SELECT user_id FROM meeting_participants
		WHERE meeting_id = $1 AND hand_raised AND NOT can_publish AND user_id <> $2
		ORDER BY user_id`, m.ID, p.UserID)
	if err != nil {
		return participation{}, err
	}
	defer rows.Close()

	for rows.Next() {
		var hand pendingHand
		if err := rows.Scan(&hand.UserID); err != nil {
			return participation{}, err
		}
		result.PendingHands = append(result.PendingHands, hand)
	}
	return result, rows.Err()
}

func (h *handler) participation(w http.ResponseWriter, r *http.Request, p Principal) error {
	// Опрос не блокирует строку встречи и не задерживает join/end/approve.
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

func (h *handler) approve(w http.ResponseWriter, r *http.Request, p Principal) error {
	_, err := h.locked(r.Context(), r.PathValue("meeting_id"), p, func(tx pgx.Tx, m *meeting) error {
		if !m.host(p) {
			return forbidden
		}
		if m.States.Meeting != "live" {
			return invalidState
		}

		return approveParticipant(r.Context(), tx, m.ID, r.PathValue("user_id"))
	})
	if err != nil {
		return err
	}

	w.WriteHeader(http.StatusNoContent)
	return nil
}
