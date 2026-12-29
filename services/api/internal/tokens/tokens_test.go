package tokens

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"dipl/api/internal/meetings"
	"dipl/api/internal/routing"
	"github.com/golang-jwt/jwt/v5"
)

func TestBearerScope(t *testing.T) {
	key := AccessKey("test issuer secret")

	for _, tc := range []struct {
		name   string
		modify func(jwt.MapClaims)
		valid  bool
	}{
		// В остальных случаях меняется ровно одно условие действующего пропуска.
		{"viewer", func(jwt.MapClaims) {}, true},
		{"not scoped", func(c jwt.MapClaims) { delete(c, "meeting_id") }, false},
		{"ambiguous", func(c jwt.MapClaims) { c["organizer"] = true }, false},
		{"wildcard", func(c jwt.MapClaims) { c["meeting_id"] = "*" }, false},
		{"guest name", func(c jwt.MapClaims) { c["display_name"] = "Анна" }, true},
		{"unnormalized name", func(c jwt.MapClaims) { c["display_name"] = " Анна " }, false},
		{"long name", func(c jwt.MapClaims) { c["display_name"] = strings.Repeat("я", 65) }, false},
		{"control name", func(c jwt.MapClaims) { c["display_name"] = "a\nb" }, false},
		{"bidi name", func(c jwt.MapClaims) { c["display_name"] = "a\u202eb" }, false},
		{"unnormalized whitespace", func(c jwt.MapClaims) { c["display_name"] = "\u0085Анна\u0085" }, false},
		{"preserved format character", func(c jwt.MapClaims) { c["display_name"] = "\ufeffАнна" }, true},
		{"organizer name", func(c jwt.MapClaims) { delete(c, "meeting_id"); c["organizer"] = true; c["display_name"] = "Анна" }, false},

		{"missing expiration", func(c jwt.MapClaims) { delete(c, "exp") }, false},
		{"expired", func(c jwt.MapClaims) { c["exp"] = 1 }, false},
		{"different service", func(c jwt.MapClaims) { c["aud"] = "other" }, false},
		{"untrusted issuer", func(c jwt.MapClaims) { c["iss"] = "other" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := jwt.MapClaims{"iss": "vks", "aud": "vks-api", "sub": "user", "meeting_id": "m", "exp": time.Now().Add(time.Hour).Unix()}
			tc.modify(c)

			raw, err := jwt.NewWithClaims(jwt.SigningMethodHS256, c).SignedString([]byte(key))
			if err != nil {
				t.Fatal(err)
			}

			r := httptest.NewRequest("GET", "/", nil)
			r.Header.Set("Authorization", "Bearer "+raw)

			principal, err := key.Authenticate(r)
			if (err == nil) != tc.valid || (tc.valid && (principal.MeetingID != "m" || principal.UserID != "user" || principal.Organizer)) {
				t.Fatalf("unexpected access: %+v, %v", principal, err)
			}
		})
	}
}

func TestAccessGuestRoundTrip(t *testing.T) {
	key := AccessKey("test API signing secret with enough bytes")
	for _, p := range []meetings.Principal{
		{UserID: "guest_random", MeetingID: "meeting", DisplayName: "Анна"},
		{UserID: "guest_random", MeetingID: "meeting", DisplayName: strings.Repeat("я", 64)},
		{UserID: "invited", MeetingID: "meeting"},
		{UserID: "host", Organizer: true},
	} {
		before := time.Now()
		raw, err := key.Issue(p)
		if err != nil {
			t.Fatal(err)
		}
		got, expiry, err := key.Verify(raw)
		if err != nil || got != p || expiry.Before(before.Add(time.Hour-time.Second)) || expiry.After(time.Now().Add(time.Hour)) {
			t.Fatalf("roundtrip=%+v expiry=%v err=%v", got, expiry, err)
		}
		r := httptest.NewRequest("GET", "/", nil)
		r.Header.Set("Authorization", "Bearer "+raw)
		got, err = key.Authenticate(r)
		if err != nil || got != p {
			t.Fatalf("REST roundtrip=%+v err=%v", got, err)
		}
		for _, headers := range [][]string{{"Bearer " + raw, "Bearer " + raw}, {"Bearer " + raw + " extra"}, {"Bearer  " + raw}, {raw}, {"Basic " + raw}, {}} {
			r.Header.Del("Authorization")
			for _, value := range headers {
				r.Header.Add("Authorization", value)
			}
			if _, err := key.Authenticate(r); err == nil {
				t.Fatal("accepted ambiguous or missing Bearer")
			}
		}
	}
	for _, p := range []meetings.Principal{
		{UserID: "acct_user", SessionKind: "account", Organizer: true},
		{UserID: "anon_user", SessionKind: "anonymous", MeetingID: "meeting", DisplayName: "Анна"},
		{UserID: "guest", MeetingID: "meeting", DisplayName: " Анна"},
		{UserID: "guest", MeetingID: "meeting", DisplayName: "a\u2066b"},
		{UserID: "guest", MeetingID: "meeting", DisplayName: strings.Repeat("я", 65)},
		{UserID: "host", Organizer: true, DisplayName: "Анна"},
		{UserID: "guest", DisplayName: "Анна"},
	} {
		if _, err := key.Issue(p); err == nil {
			t.Fatalf("issued invalid principal %+v", p)
		}
	}
	livekit := LiveKitKey{"livekit", []byte(key)}
	connection, err := livekit.connection(routing.Node{ID: "origin", RootID: "origin", RootStartedAt: 1700000000.125}, "meeting", "guest_random", "join", meetings.JoinIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := key.Verify(connection.Token); err == nil {
		t.Fatal("LiveKit token accepted as API token")
	}
}

func TestRecorderCanOnlySubscribeInOneRoom(t *testing.T) {
	key := LiveKitKey{"origin-key", []byte("test livekit secret")}
	now := time.Unix(1700000000, 0)
	raw, err := key.RecorderToken("room", "recording-id", now)
	if err != nil {
		t.Fatal(err)
	}

	token, err := jwt.Parse(raw, func(*jwt.Token) (any, error) { return key.Secret, nil },
		jwt.WithIssuer(key.APIKey), jwt.WithSubject("recorder:recording-id"),
		jwt.WithTimeFunc(func() time.Time { return now }), jwt.WithExpirationRequired())
	if err != nil {
		t.Fatal(err)
	}

	claims := token.Claims.(jwt.MapClaims)
	video := claims["video"].(map[string]any)
	if video["room"] != "room" || video["roomJoin"] != true || video["hidden"] != true || video["recorder"] != true ||
		video["canPublish"] != false || video["canPublishData"] != false || video["canSubscribe"] != true ||
		int64(claims["exp"].(float64)) != now.Add(time.Minute).Unix() {
		t.Fatal("неверные полномочия или срок служебного JWT")
	}
}

func TestBridgeTokensAllowVisibleBidirectionalRelayOnBothNodes(t *testing.T) {
	now := time.Unix(1700000000, 999999999)
	for _, node := range []string{"origin-key", "edge-key"} {
		key := LiveKitKey{node, []byte(node + " livekit secret")}
		raw, err := key.BridgeToken("meeting", "edge-1", "origin-1", "cmd", 1700000000.125, now)
		if err != nil {
			t.Fatal(err)
		}
		token, err := jwt.Parse(raw, func(*jwt.Token) (any, error) { return key.Secret, nil },
			jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer(key.APIKey), jwt.WithSubject("bridge:edge-1"),
			jwt.WithTimeFunc(func() time.Time { return now }), jwt.WithExpirationRequired())
		if err != nil {
			t.Fatal(err)
		}
		claims := token.Claims.(jwt.MapClaims)
		video := claims["video"].(map[string]any)
		attributes := claims["attributes"].(map[string]any)
		if attributes["vks_root_id"] != "origin-1" || attributes["vks_root_started_at"] != "1700000000.125" || attributes["vks_bridge_command"] != "cmd" ||
			video["canUpdateOwnMetadata"] != false || video["room"] != "meeting" || video["roomJoin"] != true ||
			video["canPublish"] != true || video["canSubscribe"] != true ||
			video["hidden"] != false || video["canPublishData"] != false ||
			int64(claims["nbf"].(float64)) != now.Unix() ||
			int64(claims["exp"].(float64)) != now.Unix()+60 {
			t.Fatal("bridge JWT has incorrect identity, room, privileges or lifetime")
		}
	}
}

func TestViewerGrants(t *testing.T) {
	k := LiveKitKey{"origin-key", []byte("test livekit secret")}
	conn, err := k.connection(routing.Node{ID: "origin-1", RootID: "origin-1", RootStartedAt: 1700000000.125}, "room", "viewer", "join_123", meetings.JoinIdentity{})
	if err != nil {
		t.Fatal(err)
	}

	token, err := jwt.Parse(conn.Token, func(*jwt.Token) (any, error) { return k.Secret, nil }, jwt.WithIssuer("origin-key"), jwt.WithSubject("viewer"), jwt.WithExpirationRequired())
	if err != nil {
		t.Fatal(err)
	}

	c := token.Claims.(jwt.MapClaims)
	video := c["video"].(map[string]any)
	viewOnly := video["canPublish"] == false && video["canPublishData"] == false
	allowedRoom := video["roomJoin"] == true && video["room"] == "room" && video["canSubscribe"] == true

	if _, ok := c["attributes"].(map[string]any)["vks_bridge_session"]; ok {
		t.Fatal("Origin JWT must not depend on a relay")
	}
	if !viewOnly || !allowedRoom || int64(c["exp"].(float64)) != conn.ExpiresAt.Unix() {
		t.Fatal("viewer permissions or expiration mismatch")
	}
}
