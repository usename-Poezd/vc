package meetings

import (
	"errors"
	"net/http"

	"dipl/api/internal/identifier"

	"github.com/jackc/pgx/v5"
)

func (h *handler) audio(w http.ResponseWriter, r *http.Request, p Principal) error {
	var input struct {
		NodeID string `json:"node_id"`
	}
	if err := decodeJSON(w, r, &input); err != nil {
		return err
	}
	if !identifier.Valid(input.NodeID) {
		return invalidRequest
	}

	var token string
	_, err := h.locked(r.Context(), r.PathValue("meeting_id"), p, func(tx pgx.Tx, m *meeting) error {
		if m.States.Meeting != "live" {
			return invalidState
		}
		var joinedNode *string
		err := tx.QueryRow(r.Context(), `SELECT last_joined_node_id FROM meeting_participants
			WHERE meeting_id = $1 AND user_id = $2`, m.ID, p.UserID).Scan(&joinedNode)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && (joinedNode == nil || *joinedNode != input.NodeID)) {
			return forbidden
		}
		if err != nil {
			return err
		}

		// The meeting lock serializes this command with join and end. The
		// publisher must flush Core NATS before a subscriber JWT is returned.
		token, err = h.placement.Audio(r.Context(), input.NodeID, m.ID, p.UserID)
		return err
	})
	if err != nil {
		return err
	}

	writeJSON(w, http.StatusOK, struct {
		Token string `json:"token"`
	}{token})
	return nil
}
