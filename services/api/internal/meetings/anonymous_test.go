package meetings

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAnonymousGatesBeforeDatabase(t *testing.T) {
	for _, tc := range []struct {
		path, body                string
		enabled, bearer, selected bool
		status                    int
		code                      string
	}{
		{"auth/prepare-anonymous", `{}`, false, false, false, 403, "anonymous_disabled"},
		{"anonymous-meetings", `{}`, false, false, true, 403, "anonymous_disabled"},
		{"auth/prepare-anonymous", `{}`, true, true, false, 403, "forbidden"},
		{"anonymous-meetings", `{"title":"A","display_name":"B"}`, true, true, true, 403, "forbidden"},
		{"auth/prepare-anonymous", `{}`, true, false, true, 400, "invalid_request"},
		{"auth/prepare-anonymous", `{"role":"host"}`, true, false, false, 400, "invalid_request"},
		{"anonymous-meetings", `{"title":"A","display_name":"B"}`, true, false, true, 401, "unauthenticated"},
		{"anonymous-meetings", `{"title":"A"}`, true, false, true, 400, "invalid_request"},
		{"anonymous-meetings", `{"title":"A","display_name":"B","default_permissions":{"screen":true}}`, true, false, true, 400, "invalid_request"},
	} {
		r := browserRequestForTest(tc.path, tc.body)
		if tc.bearer {
			r.Header.Set("Authorization", "Bearer invalid")
		}
		if tc.selected {
			r.Header.Set(sessionHeader, "ses_draft")
		}
		w := httptest.NewRecorder()
		New(nil, nil, nil, nil, tc.enabled).ServeHTTP(w, r)
		if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.code) || w.Header().Get("Set-Cookie") != "" {
			t.Fatalf("%s: wanted %s, got %d", tc.path, tc.code, w.Code)
		}
	}
}
