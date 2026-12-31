package mediaresource

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"dipl/api/internal/routing"
)

func TestManagementExactTupleAndAuthentication(t *testing.T) {
	secret := strings.Repeat("s", 32)
	operations := []string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer "+secret {
			t.Error("unauthenticated management request")
			w.WriteHeader(401)
			return
		}
		operations = append(operations, r.URL.Path)
		var req request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		if req.MeetingID != "meeting" {
			t.Error("wrong meeting")
		}
		switch r.URL.Path {
		case "/vks/rtc/inspect":
			_, _ = w.Write([]byte(`{"exists":false,"participants":[{"user_id":"person","session_id":"session","sid":"","state":"pending"}]}`))
		case "/vks/rtc/close":
			if req.UserID != "person" || req.SessionID != "session" || req.SID != "PA_exact" {
				t.Error("close lost exact tuple")
			}
		case "/vks/rtc/end":
		default:
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	resources := map[string]routing.Resource{"resource": {ID: "resource", ManagementURL: server.URL, ManagementToken: secret}}
	client, err := New(resources)
	if err != nil {
		t.Fatal(err)
	}
	// The registry is copied, so a caller cannot switch a trusted upstream later.
	resources["resource"] = routing.Resource{}
	room, err := client.Inspect(context.Background(), "resource", "meeting")
	if err != nil || room.Exists || len(room.Participants) != 1 || room.Participants[0].State != "pending" {
		t.Fatalf("room=%+v err=%v", room, err)
	}
	if err = client.Close(context.Background(), "resource", "meeting", "person", "session", "PA_exact"); err != nil {
		t.Fatal(err)
	}
	if err = client.End(context.Background(), "resource", "meeting"); err != nil {
		t.Fatal(err)
	}
	if strings.Join(operations, ",") != "/vks/rtc/inspect,/vks/rtc/close,/vks/rtc/end" {
		t.Fatalf("operations=%v", operations)
	}
}

func TestManagementUnknownAndMalformedAreNeverEmpty(t *testing.T) {
	for _, body := range []string{`null`, `{}`, `{"participants":[]}`, `{"exists":false,"participants":[{"user_id":"person","session_id":"session","state":"pending","sid":"bad"}]}`, `{"exists":true,"participants":[{"user_id":"person","session_id":"session","state":"joining","sid":""}]}`, strings.Repeat(" ", 256*1024+1)} {
		t.Run(body[:min(len(body), 40)], func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(body)) }))
			defer server.Close()
			client, err := New(map[string]routing.Resource{"node": {ID: "node", ManagementURL: server.URL, ManagementToken: strings.Repeat("s", 32)}})
			if err != nil {
				t.Fatal(err)
			}
			if _, err = client.Inspect(context.Background(), "node", "meeting"); err == nil {
				t.Fatal("malformed response became authoritative empty room")
			}
			if _, err = client.Inspect(context.Background(), "unknown", "meeting"); err == nil {
				t.Fatal("unknown resource became empty")
			}
		})
	}
}

func TestManagementUnavailableRedirectAndCancellation(t *testing.T) {
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusServiceUnavailable} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", "http://example.invalid/secret")
			w.WriteHeader(status)
		}))
		client, err := New(map[string]routing.Resource{"node": {ID: "node", ManagementURL: server.URL, ManagementToken: strings.Repeat("s", 32)}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = client.Inspect(context.Background(), "node", "meeting"); err == nil {
			t.Fatal("unconfirmed inspect succeeded")
		}
		if err = client.Close(context.Background(), "node", "meeting", "person", "session", "PA_exact"); err == nil {
			t.Fatal("unconfirmed close succeeded")
		}
		if err = client.End(context.Background(), "node", "meeting"); err == nil {
			t.Fatal("unconfirmed end succeeded")
		}
		server.Close()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err = client.Inspect(ctx, "node", "meeting"); err == nil {
			t.Fatal("canceled inspect succeeded")
		}
	}
}
