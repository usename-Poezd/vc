package meetings

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

func (h *handler) create(w http.ResponseWriter, r *http.Request, p Principal) error {
	if !p.Organizer {
		return forbidden
	}

	var input struct {
		Title    string          `json:"title"`
		Scenario string          `json:"scenario"`
		Mode     json.RawMessage `json:"mode"`
	}
	if err := decodeJSON(w, r, &input); err != nil {
		return err
	}
	if n := utf8.RuneCountInString(input.Title); n < 1 || n > 256 || strings.IndexByte(input.Title, 0) >= 0 || (input.Scenario != "lecture" && input.Scenario != "hr_interview") {
		return invalidRequest
	}

	mode := "webinar"
	if len(input.Mode) != 0 {
		var supplied string
		if err := json.Unmarshal(input.Mode, &supplied); err != nil || (supplied != "conference" && supplied != "webinar") {
			return invalidRequest
		}
		mode = supplied
	}

	m, err := h.insertMeeting(r.Context(), input.Title, input.Scenario, mode, p.UserID)
	if err != nil {
		return err
	}
	w.Header().Set("Location", "/v1/meetings/"+m.ID)
	writeJSON(w, http.StatusCreated, m)
	return nil
}

func (h *handler) get(w http.ResponseWriter, r *http.Request, p Principal) error {
	m, err := h.load(r.Context(), h.db, r.PathValue("meeting_id"), p, false)
	if err != nil {
		return err
	}

	writeJSON(w, http.StatusOK, m)
	return nil
}

func (h *handler) list(w http.ResponseWriter, r *http.Request, p Principal) error {
	limit, cursor, err := parsePage(r)
	if err != nil {
		return err
	}

	items, err := h.listMeetings(r.Context(), p, limit, cursor)
	if err != nil {
		return err
	}
	var next *string
	if len(items) > limit {
		items = items[:limit]
		last := items[limit-1]
		data, err := json.Marshal(pageCursor{CreatedAt: last.CreatedAt, MeetingID: last.ID})
		if err != nil {
			return err
		}

		encoded := base64.RawURLEncoding.EncodeToString(data)
		next = &encoded
	}

	writeJSON(w, http.StatusOK, struct {
		Items      []meeting `json:"items"`
		NextCursor *string   `json:"next_cursor"`
	}{items, next})
	return nil
}

func (h *handler) changeState(action string) operation {
	return func(w http.ResponseWriter, r *http.Request, p Principal) error {
		m, err := h.locked(r.Context(), r.PathValue("meeting_id"), p, func(tx pgx.Tx, m *meeting) error {
			if !m.host(p) {
				return forbidden
			}

			next, changed, err := transition(m.States.Meeting, action)
			if err != nil || !changed {
				return err
			}

			var origin string
			if action == "start" {
				origin, err = h.placement.Start(r.Context(), m.ID)
				if err != nil {
					return noCapacity
				}
			}

			updated, err := updateMeetingState(r.Context(), tx, m.ID, next, origin)
			if err == nil {
				*m = updated
			}
			return err
		})
		if err != nil {
			return err
		}

		writeJSON(w, http.StatusOK, m)
		return nil
	}
}
