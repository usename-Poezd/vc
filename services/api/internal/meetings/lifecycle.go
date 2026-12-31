package meetings

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

func (h *handler) create(w http.ResponseWriter, r *http.Request, p Principal) error {
	if !p.canCreate() {
		return forbidden
	}

	var raw json.RawMessage
	if err := decodeJSON(w, r, &raw); err != nil {
		return err
	}
	title, _, defaults, err := parseCreation(raw, false)
	if err != nil {
		return err
	}
	if p.SessionKind == "account" {
		if err := takeLimit(r.Context(), h.db, "account_create", []byte(p.UserID), 10); err != nil {
			return err
		}
	}
	m, err := insertMeeting(r.Context(), h.db, title, p.UserID, p.SessionKind, defaults)
	if err != nil {
		return err
	}
	w.Header().Set("Location", "/v1/meetings/"+m.ID)
	writeJSON(w, http.StatusCreated, m)
	return nil
}

func parseCreation(raw json.RawMessage, anonymous bool) (title, name string, defaults MediaPermissions, err error) {
	if !utf8.Valid(raw) {
		return "", "", MediaPermissions{}, invalidRequest
	}
	var input struct {
		Title              string
		Name               string
		DefaultPermissions json.RawMessage
	}
	fields := map[string]any{"title": &input.Title, "default_permissions": &input.DefaultPermissions}
	withoutDefaults := map[string]any{"title": &input.Title}
	if anonymous {
		fields["display_name"], withoutDefaults["display_name"] = &input.Name, &input.Name
	}
	// Both forms require exact, unique keys rather than struct case folding.
	if !permissionObject(raw, fields) && !permissionObject(raw, withoutDefaults) {
		return "", "", MediaPermissions{}, invalidRequest
	}
	if n := utf8.RuneCountInString(input.Title); n < 1 || n > 256 || strings.IndexByte(input.Title, 0) >= 0 {
		return "", "", MediaPermissions{}, invalidRequest
	}
	if anonymous {
		name, err = NormalizeDisplayName(input.Name)
		if err != nil {
			return "", "", MediaPermissions{}, err
		}
	}
	if len(input.DefaultPermissions) != 0 {
		var supplied struct {
			Microphone *bool `json:"microphone"`
			Camera     *bool `json:"camera"`
			Screen     *bool `json:"screen"`
		}
		if !permissionObject(input.DefaultPermissions, map[string]any{
			"microphone": &supplied.Microphone, "camera": &supplied.Camera, "screen": &supplied.Screen,
		}) || supplied.Microphone == nil || supplied.Camera == nil || supplied.Screen == nil {
			return "", "", MediaPermissions{}, invalidRequest
		}
		defaults = MediaPermissions{Microphone: *supplied.Microphone, Camera: *supplied.Camera, Screen: *supplied.Screen}
	}
	return input.Title, name, defaults, nil
}

func (h *handler) get(w http.ResponseWriter, r *http.Request, p Principal) error {
	m, err := h.load(r.Context(), h.db, r.PathValue("meeting_id"), p, false)
	if err != nil {
		return err
	}

	if p.SessionKind == "" && !p.Organizer && p.MeetingID != "" && p.DisplayName != "" {
		m.ManifestKey, m.MediaKey = nil, nil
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
	if p.SessionKind == "" && !p.Organizer && p.MeetingID != "" && p.DisplayName != "" {
		for i := range items {
			items[i].ManifestKey, items[i].MediaKey = nil, nil
		}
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
			if action == "start" && m.expired {
				return invalidState
			}

			var root, recorder string
			if action == "start" {
				root, err = h.placement.Start(r.Context(), m.ID)
				if err != nil {
					return noCapacity
				}
				recorder = h.placement.RecorderNode(root)
			}

			updated, err := updateMeetingState(r.Context(), tx, m.ID, next, root, recorder)
			if action == "start" && errors.Is(err, pgx.ErrNoRows) {
				return invalidState
			}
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
