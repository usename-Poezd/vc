// Package signaling is the authenticated, bounded public LiveKit signaling entry.
package signaling

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/url"
)

const maxJoin = 256 << 10
const maxFrame = 1 << 20

var errProtocol = errors.New("invalid signaling request")

type wireField struct {
	number  int
	kind    byte
	integer uint64
	data    []byte
}

// walkWire visits protobuf fields without allocating a second copy of payloads.
func walkWire(b []byte, visit func(wireField) error) error {
	for len(b) > 0 {
		tag, n := binary.Uvarint(b)
		if n <= 0 || tag>>3 == 0 {
			return errProtocol
		}
		b = b[n:]
		if tag>>3 > (1<<29)-1 {
			return errProtocol
		}
		f := wireField{number: int(tag >> 3), kind: byte(tag & 7)}
		switch tag & 7 {
		case 0:
			v, n := binary.Uvarint(b)
			if n <= 0 {
				return errProtocol
			}
			f.integer = v
			b = b[n:]
		case 1:
			if len(b) < 8 {
				return errProtocol
			}
			b = b[8:]
		case 2:
			size, n := binary.Uvarint(b)
			if n <= 0 || size > uint64(len(b)-n) {
				return errProtocol
			}
			b = b[n:]
			f.data = b[:int(size)]
			b = b[int(size):]
		case 5:
			if len(b) < 4 {
				return errProtocol
			}
			b = b[4:]
		default:
			return errProtocol
		}
		if err := visit(f); err != nil {
			return err
		}
	}
	return nil
}

type connectParams struct {
	token     string
	reconnect bool
	sid       string
}

func parseConnect(q url.Values, v1 bool) (connectParams, error) {
	var p connectParams
	for _, v := range q {
		if len(v) != 1 {
			return p, errProtocol
		}
	}
	p.token = q.Get("access_token")
	if q.Get("publish") != "" || q.Get("metadata") != "" || q.Get("attributes") != "" || q.Get("room") != "" || q.Get("identity") != "" {
		return p, errProtocol
	}
	wrapped := q.Get("join_request")
	if wrapped == "" {
		if v1 {
			return p, errProtocol
		}
		switch q.Get("reconnect") {
		case "", "0", "false":
		case "1", "true":
			p.reconnect = true
		default:
			return p, errProtocol
		}
		p.sid = q.Get("sid")
	} else {
		if len(wrapped) > maxJoin*2 {
			return p, errProtocol
		}
		raw, err := base64.URLEncoding.DecodeString(wrapped)
		if err != nil || len(raw) > maxJoin {
			return p, errProtocol
		}
		var compressed []byte
		var compression uint64
		var seen uint8
		if err = walkWire(raw, func(f wireField) error {
			switch f.number {
			case 1:
				if seen&1 != 0 || f.kind != 0 {
					return errProtocol
				}
				seen |= 1
				compression = f.integer
			case 2:
				if seen&2 != 0 || f.kind != 2 {
					return errProtocol
				}
				seen |= 2
				compressed = f.data
			}
			return nil
		}); err != nil {
			return p, err
		}
		join := compressed
		switch compression {
		case 0:
		case 1:
			z, err := gzip.NewReader(bytes.NewReader(compressed))
			if err != nil {
				return p, errProtocol
			}
			join, err = io.ReadAll(io.LimitReader(z, maxJoin+1))
			z.Close()
			if err != nil || len(join) > maxJoin {
				return p, errProtocol
			}
		default:
			return p, errProtocol
		}
		if len(join) == 0 || len(join) > maxJoin {
			return p, errProtocol
		}
		var reconnectSeen, sidSeen bool
		if err = walkWire(join, func(f wireField) error {
			switch f.number {
			case 3, 4:
				if f.kind != 2 || len(f.data) > 0 {
					return errProtocol
				}
			case 7:
				if reconnectSeen || f.kind != 0 || f.integer > 1 {
					return errProtocol
				}
				reconnectSeen = true
				p.reconnect = f.integer != 0
			case 9:
				if sidSeen || f.kind != 2 {
					return errProtocol
				}
				sidSeen = true
				p.sid = string(f.data)
			}
			return nil
		}); err != nil {
			return p, err
		}
		// The wrapped request is authoritative. Conflicting legacy fields are not forwarded.
		if q.Get("reconnect") != "" || q.Get("sid") != "" {
			return p, errProtocol
		}
	}
	if p.reconnect != (p.sid != "") {
		return p, errProtocol
	}
	return p, nil
}

type signalEvent struct {
	sid, user, room, refresh string
	joined, resumed, denied  bool
}

func parseSignal(kind int, b []byte) (signalEvent, error) {
	var e signalEvent
	if kind == 1 {
		var m map[string]json.RawMessage
		if err := json.Unmarshal(b, &m); err != nil {
			return e, errProtocol
		}
		if raw, ok := m["join"]; ok {
			var j struct {
				Participant      struct{ Sid, Identity string }
				Room             struct{ Name string }
				AlternativeURL   string `json:"alternativeUrl"`
				AlternativeSnake string `json:"alternative_url"`
			}
			if json.Unmarshal(raw, &j) != nil {
				return e, errProtocol
			}
			e.joined = true
			e.sid = j.Participant.Sid
			e.user = j.Participant.Identity
			e.room = j.Room.Name
			e.denied = j.AlternativeURL != "" || j.AlternativeSnake != ""
		}
		if raw, ok := m["refreshToken"]; ok {
			if json.Unmarshal(raw, &e.refresh) != nil || e.refresh == "" {
				return e, errProtocol
			}
		}
		if raw, ok := m["refresh_token"]; ok {
			if e.refresh != "" || json.Unmarshal(raw, &e.refresh) != nil || e.refresh == "" {
				return e, errProtocol
			}
		}
		_, e.resumed = m["reconnect"]
		if _, ok := m["roomMoved"]; ok {
			e.denied = true
		}
		if _, ok := m["room_moved"]; ok {
			e.denied = true
		}
		if raw, ok := m["leave"]; ok {
			var l map[string]json.RawMessage
			if json.Unmarshal(raw, &l) != nil {
				return e, errProtocol
			}
			if _, ok := l["regions"]; ok {
				e.denied = true
			}
		}
		if len(m) != 1 {
			return e, errProtocol
		}
		return e, nil
	}
	if kind != 2 {
		return e, errProtocol
	}
	fields := 0
	err := walkWire(b, func(f wireField) error {
		fields++
		if fields > 1 {
			return errProtocol
		}
		if (f.number == 18 && f.kind != 0) || (f.number != 18 && f.kind != 2) {
			return errProtocol
		}
		switch f.number {
		case 1:
			e.joined = true
			return walkWire(f.data, func(j wireField) error {
				switch j.number {
				case 1:
					return walkWire(j.data, func(r wireField) error {
						if r.number == 2 {
							e.room = string(r.data)
						}
						return nil
					})
				case 2:
					return walkWire(j.data, func(p wireField) error {
						if p.number == 1 {
							e.sid = string(p.data)
						}
						if p.number == 2 {
							e.user = string(p.data)
						}
						return nil
					})
				case 7:
					if len(j.data) > 0 {
						e.denied = true
					}
				}
				return nil
			})
		case 8:
			return walkWire(f.data, func(l wireField) error {
				if l.number == 4 {
					e.denied = true
				}
				return nil
			})
		case 16:
			if len(f.data) == 0 {
				return errProtocol
			}
			e.refresh = string(f.data)
		case 19:
			e.resumed = true
		case 24:
			e.denied = true
		}
		return nil
	})
	if fields == 0 {
		return e, errProtocol
	}
	return e, err
}
