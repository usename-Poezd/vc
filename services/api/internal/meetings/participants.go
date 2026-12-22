package meetings

import (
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
		if speaker && !m.host(p) {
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
		connection, err = h.placement.Join(r.Context(), m.ID, p.UserID, speaker)
		if err != nil {
			return noCapacity
		}

		connection.ExpiresAt = connection.ExpiresAt.UTC()
		return insertParticipant(r.Context(), tx, m.ID, p.UserID)
	})
	if err != nil {
		return err
	}

	writeJSON(w, http.StatusOK, connection)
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
