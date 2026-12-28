package roomcontrol

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/nats-io/nats.go"
)

// Bus connects the API to actual RTC rooms. It never routes peer traffic.
type Bus struct {
	nc     *nats.Conn
	node   string
	mu     sync.Mutex
	rooms  map[string]*Room
	closed bool
}

func Connect(node, endpoint, password, ca string) (*Bus, error) {
	u, err := url.Parse(endpoint)
	if !ValidID(node) || password == "" || err != nil || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Opaque != "" {
		return nil, errors.New("invalid room control NATS settings")
	}
	b := &Bus{node: node, rooms: make(map[string]*Room)}
	opts := []nats.Option{
		nats.Name("audio-" + node), nats.UserInfo("audio-"+node, password), nats.NoEcho(),
		nats.CustomInboxPrefix("_INBOX.permissions." + node), nats.MaxReconnects(-1),
		nats.ReconnectBufSize(-1), nats.ReconnectWait(time.Second), nats.Timeout(2 * time.Second),
		nats.PingInterval(2 * time.Second), nats.MaxPingsOutstanding(2),
	}
	if u.Scheme == "tls" && ca != "" {
		opts = append(opts, nats.RootCAs(ca))
	} else if u.Scheme != "nats" || ca != "" {
		return nil, errors.New("inconsistent room control TLS settings")
	}
	b.nc, err = nats.Connect(u.String(), opts...)
	if err != nil {
		return nil, err
	}
	_, err = b.nc.Subscribe("roomctl."+node+".lifecycle", b.handleLifecycle)
	if err == nil {
		_, err = b.nc.Subscribe("roomctl."+node+".occupancy", b.handleOccupancy)
	}
	if err == nil {
		err = b.nc.FlushTimeout(2 * time.Second)
	}
	if err == nil {
		err = b.nc.LastError()
	}
	if err != nil {
		b.nc.Close()
		return nil, err
	}
	return b, nil
}

func (b *Bus) BindRoom(meeting string) *Room {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || !ValidID(meeting) {
		return nil
	}
	if previous := b.rooms[meeting]; previous != nil {
		previous.close()
	}
	r := &Room{bus: b, meeting: meeting, locals: make(map[string]*LocalSession)}
	b.rooms[meeting] = r
	return r
}

func (b *Bus) UnbindRoom(r *Room) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.rooms[r.meeting] == r {
		r.close()
		delete(b.rooms, r.meeting)
	}
}

func (b *Bus) Close() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	rooms := b.rooms
	b.rooms = nil
	b.mu.Unlock()
	b.nc.Close()
	for _, r := range rooms {
		r.close()
	}
}

func (b *Bus) handleLifecycle(m *nats.Msg) {
	var q struct {
		Version int    `json:"version"`
		Meeting string `json:"meeting_id"`
		State   string `json:"state"`
	}
	if !strings.HasPrefix(m.Reply, "_INBOX.api.") || json.Unmarshal(m.Data, &q) != nil || q.Version != 1 || !ValidID(q.Meeting) || q.State != "ended" {
		return
	}
	b.mu.Lock()
	r, closed := b.rooms[q.Meeting], b.closed
	b.mu.Unlock()
	if closed {
		return
	}
	if r != nil {
		r.end().Wait()
	}
	_ = m.Respond([]byte("ok"))
}

func occupancyMeeting(data []byte) string {
	if len(data) > 512 || !utf8.Valid(data) {
		return ""
	}
	d := json.NewDecoder(bytes.NewReader(data))
	if token, err := d.Token(); err != nil || token != json.Delim('{') {
		return ""
	}
	var meeting string
	var version int
	var seenMeeting, seenVersion bool
	for d.More() {
		key, err := d.Token()
		if err != nil {
			return ""
		}
		switch key {
		case "version":
			if seenVersion || d.Decode(&version) != nil || version != 1 {
				return ""
			}
			seenVersion = true
		case "meeting_id":
			if seenMeeting || d.Decode(&meeting) != nil || !ValidID(meeting) {
				return ""
			}
			seenMeeting = true
		default:
			return ""
		}
	}
	if token, err := d.Token(); err != nil || token != json.Delim('}') || !seenMeeting || !seenVersion {
		return ""
	}
	if _, err := d.Token(); err != io.EOF {
		return ""
	}
	return meeting
}

func (b *Bus) handleOccupancy(m *nats.Msg) {
	if !strings.HasPrefix(m.Reply, "_INBOX.api.") {
		return
	}
	meeting := occupancyMeeting(m.Data)
	if meeting == "" {
		return
	}
	b.mu.Lock()
	r, closed := b.rooms[meeting], b.closed
	b.mu.Unlock()
	if closed {
		return
	}
	reply := "empty"
	if r != nil {
		r.mu.Lock()
		if len(r.locals) != 0 {
			reply = "occupied"
		}
		r.mu.Unlock()
	}
	_ = m.Respond([]byte(reply))
}
