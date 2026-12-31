// Package control управляет независимыми связями комнат одного MR через Core NATS.
package control

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"net/url"
	"regexp"
	"strconv"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

var validID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

const maxLifetime = 5 * time.Minute

type identity struct {
	Version    int    `json:"version"`
	Meeting    string `json:"meeting_id"`
	Node       string `json:"node_id"`
	Generation uint64 `json:"generation"`
	ID         string `json:"command_id"`
}

type connection struct {
	URL   string `json:"ws_url"`
	Room  string `json:"room_name"`
	Token string `json:"token"`
}

type command struct {
	identity
	Operation string      `json:"operation"`
	Issued    time.Time   `json:"issued_at"`
	Expires   time.Time   `json:"expires_at"`
	Parent    string      `json:"upstream_node_id,omitempty"`
	Upstream  *connection `json:"upstream,omitempty"`
	Edge      *connection `json:"edge,omitempty"`
	rootEpoch string
}

type status struct {
	identity
	Instance string     `json:"bridge_instance_id"`
	State    string     `json:"state"`
	Observed time.Time  `json:"observed_at"`
	Until    *time.Time `json:"ready_until,omitempty"`
	Error    *failure   `json:"error,omitempty"`
}

type failure struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

// В отличие от обычного Unmarshal не принимаем повторные ключи, null,
// варианты регистра или лишние поля (в частности, JWT в stop).
func object(d *json.Decoder, fields map[string]any) bool {
	if t, err := d.Token(); err != nil || t != json.Delim('{') {
		return false
	}
	for d.More() {
		t, err := d.Token()
		name, ok := t.(string)
		if err != nil || !ok || fields[name] == nil {
			return false
		}
		if dst, ok := fields[name].(**connection); ok {
			c := new(connection)
			if !object(d, map[string]any{"ws_url": &c.URL, "room_name": &c.Room, "token": &c.Token}) {
				return false
			}
			*dst = c
		} else if err := d.Decode(fields[name]); err != nil {
			return false
		}
		delete(fields, name)
	}
	t, err := d.Token()
	return err == nil && t == json.Delim('}')
}

func parse(data []byte, node, edgeURL string, now time.Time) (command, bool) {
	var c command
	if len(data) > 32<<10 {
		return c, false
	}
	d := json.NewDecoder(bytes.NewReader(data))
	fields := map[string]any{
		"version": &c.Version, "command_id": &c.ID, "node_id": &c.Node, "meeting_id": &c.Meeting,
		"operation": &c.Operation, "generation": &c.Generation, "issued_at": &c.Issued, "expires_at": &c.Expires,
		"upstream_node_id": &c.Parent, "upstream": &c.Upstream, "edge": &c.Edge,
	}
	if !object(d, fields) || d.Decode(new(any)) != io.EOF {
		return c, false
	}
	id, err := uuid.Parse(c.ID)
	if err != nil || id.String() != c.ID || c.Version != 1 || c.Node != node || !validID.MatchString(c.Meeting) || c.Generation == 0 {
		return c, false
	}
	if c.Issued.Location() != time.UTC || c.Expires.Location() != time.UTC || c.Issued.After(now) || !now.Before(c.Expires) || c.Expires.Sub(c.Issued) > maxLifetime {
		return c, false
	}
	if c.Operation == "stop" {
		return c, fields["upstream_node_id"] != nil && fields["upstream"] != nil && fields["edge"] != nil
	}
	if c.Operation != "start" || !validID.MatchString(c.Parent) || c.Parent == node || c.Upstream == nil || c.Edge == nil || c.Edge.URL != edgeURL || c.Upstream.URL == edgeURL {
		return c, false
	}
	// Bind both arms to one Root incarnation, including subsequent probes.
	if !validEndpoint(c.Upstream.URL) || !c.permits(c.Upstream, now) || !c.permits(c.Edge, now) {
		return command{}, false
	}
	return c, true
}

func validEndpoint(endpoint string) bool {
	u, err := url.Parse(endpoint)
	return err == nil && (u.Scheme == "ws" || u.Scheme == "wss") && u.Hostname() != "" &&
		u.User == nil && u.RawQuery == "" && !u.ForceQuery && u.Fragment == ""
}

// Ключей подписи на мосту нет: издатель команды ограничен ACL, подпись
// проверяет каждая SFU. До отправки проверяем назначение и срок обоих JWT.
func (c *command) permits(conn *connection, now time.Time) bool {
	if conn.Room != c.Meeting {
		return false
	}
	claims := jwt.MapClaims{}
	token, _, err := jwt.NewParser().ParseUnverified(conn.Token, claims)
	if err != nil || token.Method != jwt.SigningMethodHS256 || claims["sub"] != "bridge:"+c.Node {
		return false
	}
	exp, err := claims.GetExpirationTime()
	if err != nil || exp == nil || exp.Before(c.Expires) {
		return false
	}
	nbf, err := claims.GetNotBefore()
	if err != nil || nbf != nil && nbf.After(now) {
		return false
	}
	attributes, _ := claims["attributes"].(map[string]any)
	if attributes["vks_root_id"] != c.Parent || attributes["vks_bridge_command"] != c.ID {
		return false
	}
	epoch, ok := attributes["vks_root_started_at"].(string)
	if !ok {
		return false
	}
	started, err := strconv.ParseFloat(epoch, 64)
	if err != nil || !(started > 0) || math.IsInf(started, 0) || strconv.FormatFloat(started, 'f', -1, 64) != epoch {
		return false
	}
	if c.rootEpoch != "" && c.rootEpoch != epoch {
		return false
	}
	if _, present := attributes["vks_session_id"]; present {
		return false
	}
	if _, present := attributes["vks_bridge_session"]; present {
		return false
	}
	video, ok := claims["video"].(map[string]any)
	if sources, present := video["canPublishSources"]; present {
		items, valid := sources.([]any)
		if !valid || len(items) != 0 {
			return false
		}
	}
	hidden, hasHidden := video["hidden"]
	if !ok || video["room"] != c.Meeting || video["roomJoin"] != true ||
		video["canPublish"] != true || video["canSubscribe"] != true || video["canPublishData"] != false ||
		video["canUpdateOwnMetadata"] != false || hasHidden && hidden != false {
		return false
	}
	c.rootEpoch = epoch
	return true
}
