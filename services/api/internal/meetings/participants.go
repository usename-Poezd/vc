package meetings

import (
	"crypto/rand"
	"net/http"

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
		if m.States.Meeting != "live" || m.expired {
			return invalidState
		}

		joinID := rand.Text()
		var err error
		// Placement and admission commit share the meeting lock with end.
		connection, err = h.placement.Join(r.Context(), m.ID, p.UserID, joinID)
		if err != nil {
			return noCapacity
		}

		tag, err := tx.Exec(r.Context(), `UPDATE meetings
			SET join_until = statement_timestamp() + interval '1 minute'
			WHERE meeting_id = $1 AND meeting_state = 'live'
				AND (owner_kind <> 'anonymous' OR clock_timestamp() < started_at + interval '3 hours')`, m.ID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return invalidState
		}

		connection.ExpiresAt = connection.ExpiresAt.UTC()
		return insertParticipant(r.Context(), tx, m.ID, p.UserID, connection.NodeID, joinID, m.host(p), p.DisplayName)
	})
	if err != nil {
		return err
	}

	writeJSON(w, http.StatusOK, connection)
	return nil
}
