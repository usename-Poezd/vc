package meetings

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCreateRejectsNonExactOrDuplicateKeys(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
	}{
		{"case-folded source", `{"title":"Meeting","default_permissions":{"microphone":false,"Camera":true,"screen":false}}`},
		{"case-folded additional source", `{"title":"Meeting","default_permissions":{"microphone":false,"camera":false,"Camera":true,"screen":false}}`},
		{"duplicate source", `{"title":"Meeting","default_permissions":{"microphone":false,"camera":false,"camera":true,"screen":false}}`},
		{"duplicate default_permissions", `{"title":"Meeting","default_permissions":{"microphone":false,"camera":false,"screen":false},"default_permissions":{"microphone":true,"camera":true,"screen":true}}`},
		{"case-folded default_permissions", `{"title":"Meeting","Default_Permissions":{"microphone":false,"camera":false,"screen":false}}`},
		{"case-folded title", `{"Title":"Meeting"}`},
		{"duplicate title", `{"title":"First","title":"Second"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// No database: invalid input must fail before attempting persistence.
			h := New(nil, nil, func(*http.Request) (Principal, error) {
				return Principal{UserID: "host", Organizer: true}, nil
			}, nil, false)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/meetings", strings.NewReader(tc.body)))
			if w.Code != http.StatusBadRequest {
				t.Fatalf("status=%d, body=%s", w.Code, w.Body)
			}
		})
	}
}
