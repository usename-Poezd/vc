package service

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/livekit/livekit-server/pkg/roomcontrol"
	"github.com/livekit/protocol/livekit"
)

const rtcManagementBodyLimit = 4096

type rtcManagementRequest struct {
	Meeting string `json:"meeting_id"`
	User    string `json:"user_id,omitempty"`
	Session string `json:"session_id,omitempty"`
	SID     string `json:"sid,omitempty"`
}

// This route is outside LiveKit's JWT middleware: its credential belongs only
// to the trusted API resource registry, never to a browser or participant.
func newRTCManagementHandler(manager *RoomManager, next http.Handler) (http.Handler, error) {
	token := os.Getenv("RESOURCE_CONTROL_TOKEN")
	if len(token) < 32 || !roomcontrol.ValidID(os.Getenv("NODE_ID")) {
		return nil, errors.New("NODE_ID and RESOURCE_CONTROL_TOKEN (at least 32 bytes) are required")
	}
	control := manager.rtcManagementHandler(token)
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if strings.HasPrefix(req.URL.Path, "/vks/rtc/") {
			control.ServeHTTP(w, req)
			return
		}
		next.ServeHTTP(w, req)
	}), nil
}

func (r *RoomManager) rtcManagementHandler(token string) http.Handler {
	secret := sha256.Sum256([]byte("Bearer " + token))
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		provided := sha256.Sum256([]byte(req.Header.Get("Authorization")))
		if subtle.ConstantTimeCompare(secret[:], provided[:]) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if req.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		switch req.URL.Path {
		case "/vks/rtc/inspect", "/vks/rtc/close", "/vks/rtc/end":
		default:
			http.NotFound(w, req)
			return
		}
		var input rtcManagementRequest
		req.Body = http.MaxBytesReader(w, req.Body, rtcManagementBodyLimit)
		decoder := json.NewDecoder(req.Body)
		decoder.DisallowUnknownFields()
		if decoder.Decode(&input) != nil || decoder.Decode(new(any)) != io.EOF || !roomcontrol.ValidID(input.Meeting) {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		if req.URL.Path == "/vks/rtc/close" && (!roomcontrol.ValidID(input.User) || input.Session == "" || input.SID == "") {
			http.Error(w, "exact transport reference required", http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(req.Context(), 10*time.Second)
		defer cancel()
		name := livekit.RoomName(input.Meeting)
		r.lock.Lock()
		if req.URL.Path == "/vks/rtc/end" {
			if r.endedControlRooms == nil {
				r.endedControlRooms = make(map[livekit.RoomName]bool)
			}
			r.endedControlRooms[name] = true
		}
		room := r.rooms[name]
		// Copy the actual in-flight operations while holding the publication
		// lock. An expired JWT cannot register a new operation after this cut.
		var pending []roomcontrol.Transport
		if req.URL.Path == "/vks/rtc/inspect" {
			for operation := range r.pendingControlJoins {
				if operation.meeting == name {
					pending = append(pending, roomcontrol.Transport{User: operation.user, Session: operation.session, State: "pending"})
				}
			}
		}
		r.lock.Unlock()
		var err error
		switch req.URL.Path {
		case "/vks/rtc/inspect":
			participants := []roomcontrol.Transport{}
			if room != nil {
				participants = room.InspectControl()
			}
			participants = append(participants, pending...)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(struct {
				Exists       bool                    `json:"exists"`
				Participants []roomcontrol.Transport `json:"participants"`
			}{room != nil, participants})
			return
		case "/vks/rtc/close":
			if room != nil {
				err = room.CloseControlTransport(ctx, input.User, input.Session, input.SID)
			}
		case "/vks/rtc/end":
			if room != nil {
				err = room.EndControl(ctx)
			}
		}
		if err != nil {
			http.Error(w, "RTC cleanup unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, "{}\n")
	})
}
