package meetings

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"dipl/api/internal/identifier"
)

// NormalizeDisplayName trims surrounding whitespace and validates a display-only name.
func NormalizeDisplayName(name string) (string, error) {
	if !utf8.ValidString(name) {
		return "", invalidRequest
	}
	name = strings.TrimSpace(name)
	for _, r := range name {
		if unicode.IsControl(r) || r == '\u2028' || r == '\u2029' || r == '\u061c' || r == '\u200e' || r == '\u200f' || (r >= '\u202a' && r <= '\u202e') || (r >= '\u2066' && r <= '\u2069') {
			return "", invalidRequest
		}
	}
	if n := utf8.RuneCountInString(name); n < 1 || n > 64 {
		return "", invalidRequest
	}
	return name, nil
}

func (h *handler) guest(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	id := r.PathValue("meeting_id")
	if !identifier.Valid(id) {
		writeError(w, invalidRequest)
		return
	}
	var raw json.RawMessage
	var name string
	if decodeJSON(w, r, &raw) != nil || !permissionObject(raw, map[string]any{"display_name": &name}) {
		writeError(w, invalidRequest)
		return
	}
	name, err := NormalizeDisplayName(name)
	if err != nil {
		writeError(w, invalidRequest)
		return
	}
	p := Principal{UserID: "guest_" + rand.Text(), MeetingID: id, DisplayName: name}
	m, err := h.load(ctx, h.db, id, p, false)
	if err != nil {
		writeError(w, err)
		return
	}
	if m.expired || (m.States.Meeting != "scheduled" && m.States.Meeting != "live") {
		writeError(w, invalidState)
		return
	}
	token, err := h.issue(p)
	if err != nil {
		writeError(w, unavailable)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		Token string `json:"token"`
	}{token})
}
