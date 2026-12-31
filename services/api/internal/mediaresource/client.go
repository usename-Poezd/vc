package mediaresource

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"dipl/api/internal/identifier"
	"dipl/api/internal/routing"
)

// Participant is a local human transport, including transports not yet ACTIVE.
type Participant struct {
	UserID    string `json:"user_id"`
	SessionID string `json:"session_id"`
	SID       string `json:"sid"`
	State     string `json:"state"`
}
type Room struct {
	Exists       bool          `json:"exists"`
	Participants []Participant `json:"participants"`
}
type Client struct {
	resources map[string]routing.Resource
	http      *http.Client
}

func New(resources map[string]routing.Resource) (*Client, error) {
	copy := make(map[string]routing.Resource, len(resources))
	for id, r := range resources {
		u, err := url.Parse(r.ManagementURL)
		if !identifier.Valid(id) || r.ID != id || err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || len(r.ManagementToken) < 32 {
			return nil, errors.New("invalid media resource management configuration")
		}
		copy[id] = r
	}
	return &Client{resources: copy, http: &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

type request struct {
	MeetingID string `json:"meeting_id"`
	UserID    string `json:"user_id,omitempty"`
	SessionID string `json:"session_id,omitempty"`
	SID       string `json:"sid,omitempty"`
}

func (c *Client) call(ctx context.Context, node, operation string, input request, out any) error {
	resource, ok := c.resources[node]
	if !ok {
		return errors.New("unknown media resource")
	}
	body, err := json.Marshal(input)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(resource.ManagementURL, "/")+"/vks/rtc/"+operation, bytes.NewReader(body))
	if err != nil {
		return errors.New("invalid media resource request")
	}
	req.Header.Set("Authorization", "Bearer "+resource.ManagementToken)
	req.Header.Set("Content-Type", "application/json")
	response, err := c.http.Do(req)
	if err != nil {
		return errors.New("media resource unavailable")
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return errors.New("media resource operation not confirmed")
	}
	if out == nil {
		n, err := io.Copy(io.Discard, io.LimitReader(response.Body, 4097))
		if err != nil {
			return errors.New("invalid media resource response")
		}
		if n > 4096 {
			return errors.New("invalid media resource response")
		}
		return nil
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 256*1024+1))
	if err != nil || len(data) > 256*1024 {
		return errors.New("invalid media resource response")
	}
	if err = json.Unmarshal(data, out); err != nil {
		return errors.New("invalid media resource response")
	}
	return nil
}
func (c *Client) Inspect(ctx context.Context, node, meeting string) (Room, error) {
	var response struct {
		Exists       *bool         `json:"exists"`
		Participants []Participant `json:"participants"`
	}
	if err := c.call(ctx, node, "inspect", request{MeetingID: meeting}, &response); err != nil {
		return Room{}, err
	}
	if response.Exists == nil {
		return Room{}, errors.New("invalid media resource response")
	}
	for _, p := range response.Participants {
		if !identifier.Valid(p.UserID) || !identifier.Valid(p.SessionID) || p.State == "" ||
			(p.SID == "" && p.State != "pending") || (p.SID != "" && (!strings.HasPrefix(p.SID, "PA_") || !identifier.Valid(p.SID))) {
			return Room{}, errors.New("invalid media resource response")
		}
	}
	return Room{Exists: *response.Exists, Participants: response.Participants}, nil
}
func (c *Client) Close(ctx context.Context, node, meeting, user, session, sid string) error {
	return c.call(ctx, node, "close", request{MeetingID: meeting, UserID: user, SessionID: session, SID: sid}, nil)
}
func (c *Client) End(ctx context.Context, node, meeting string) error {
	return c.call(ctx, node, "end", request{MeetingID: meeting}, nil)
}
