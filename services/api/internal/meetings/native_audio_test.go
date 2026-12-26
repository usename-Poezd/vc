package meetings

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestNativeAudioRequiresCurrentAuthorizedJoin(t *testing.T) {
	for _, tc := range []struct {
		name, state, scope, joinedNode, body string
		grantErr                             error
		want                                 int
	}{
		{"accepted", "live", "meeting", "edge", `{"node_id":"edge","participant_sid":"PA_Current123"}`, nil, 200},
		{"no join", "live", "meeting", "", `{"node_id":"edge","participant_sid":"PA_Current123"}`, nil, 403},
		{"old node", "live", "meeting", "origin", `{"node_id":"edge","participant_sid":"PA_Current123"}`, nil, 403},
		{"revoked access", "live", "other", "edge", `{"node_id":"edge","participant_sid":"PA_Current123"}`, nil, 404},
		{"scheduled", "scheduled", "meeting", "edge", `{"node_id":"edge","participant_sid":"PA_Current123"}`, nil, 409},
		{"ended", "ended", "meeting", "edge", `{"node_id":"edge","participant_sid":"PA_Current123"}`, nil, 409},
		{"wrong session", "live", "meeting", "edge", `{"node_id":"edge","participant_sid":"PA_Other123"}`, ErrAudioDenied, 403},
		{"unavailable", "live", "meeting", "edge", `{"node_id":"edge","participant_sid":"PA_Current123"}`, errors.New("private NATS error"), 503},
	} {
		for _, mode := range []string{"conference", "webinar"} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				h, tx, placement := workflowHandler(mode, tc.state)
				placement.audioErr = tc.grantErr
				if tc.joinedNode != "" {
					node := tc.joinedNode
					tx.nodes["guest"] = &node
				}
				w := workflowRequest(h, h.audio, tc.body, Principal{UserID: "guest", MeetingID: tc.scope})
				if w.Code != tc.want || w.Header().Get("Cache-Control") != "no-store" {
					t.Fatalf("status=%d, want=%d: %s", w.Code, tc.want, w.Body)
				}
				if tc.want == 200 {
					var result map[string]string
					if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
						t.Fatal(err)
					}
					if !reflect.DeepEqual(result, map[string]string{"audio_mode": "native", "expires_at": "2030-01-01T00:00:15Z"}) ||
						!reflect.DeepEqual(placement.audioArgs, []string{"edge", "meeting", "guest", "PA_Current123"}) {
						t.Fatal("native response leaked JWT or did not bind the authenticated user's session")
					}
				} else if strings.Contains(w.Body.String(), "token") || strings.Contains(w.Body.String(), "private NATS") || strings.Contains(w.Body.String(), "expires_at") {
					t.Fatal("failed grant leaked credentials or a successful lease")
				}
				if tc.want != 200 && tc.grantErr == nil && placement.audioCalls != 0 {
					t.Fatal("unauthorized request reached the SFU")
				}
			})
		}
	}
}

func TestAudioRequiresValidCurrentParticipantSID(t *testing.T) {
	for _, tc := range []struct {
		name, body string
	}{
		{"missing", `{"node_id":"edge"}`},
		{"null", `{"node_id":"edge","participant_sid":null}`},
		{"empty", `{"node_id":"edge","participant_sid":""}`},
		{"number", `{"node_id":"edge","participant_sid":123}`},
		{"identity", `{"node_id":"edge","participant_sid":"guest"}`},
		{"track SID", `{"node_id":"edge","participant_sid":"TR_123"}`},
		{"empty suffix", `{"node_id":"edge","participant_sid":"PA_"}`},
		{"wildcard", `{"node_id":"edge","participant_sid":"PA_*"}`},
		{"unicode", `{"node_id":"edge","participant_sid":"PA_я"}`},
		{"oversized", `{"node_id":"edge","participant_sid":"PA_` + strings.Repeat("a", 126) + `"}`},
		{"user override", `{"node_id":"edge","participant_sid":"PA_123","user_id":"host"}`},
		{"mode override", `{"node_id":"edge","participant_sid":"PA_123","audio_mode":"native"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _, placement := workflowHandler("conference", "live")
			w := workflowRequest(h, h.audio, tc.body, Principal{UserID: "guest", MeetingID: "meeting"})
			if w.Code != 400 || placement.audioCalls != 0 {
				t.Fatalf("invalid session was accepted: %d %s", w.Code, w.Body)
			}
		})
	}
}

func TestNativeJoinPreservesWebinarSpeakerAuthorization(t *testing.T) {
	for _, tc := range []struct {
		name, mode, role string
		approved         bool
		want             int
	}{
		{"conference speaker", "conference", "speaker", false, 200},
		{"conference viewer", "conference", "viewer", false, 200},
		{"unapproved webinar speaker", "webinar", "speaker", false, 403},
		{"approved webinar speaker", "webinar", "speaker", true, 200},
		{"webinar viewer", "webinar", "viewer", false, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, tx, placement := workflowHandler(tc.mode, "live")
			tx.approved = tc.approved
			w := workflowRequest(h, h.join, `{"role":"`+tc.role+`"}`, Principal{UserID: "guest", MeetingID: "meeting"})
			if w.Code != tc.want {
				t.Fatalf("status=%d, want=%d", w.Code, tc.want)
			}
			if tc.want == 403 && (placement.joinCalls != 0 || tx.commits != 0) {
				t.Fatal("native mode bypassed speaker moderation")
			}
		})
	}
}
