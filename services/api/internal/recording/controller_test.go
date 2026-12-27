package recording

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

type memoryEvents struct {
	message *nats.RawStreamMsg
	err     error
}

func (m memoryEvents) GetMsg(_ string, _ uint64, _ ...nats.JSOpt) (*nats.RawStreamMsg, error) {
	return m.message, m.err
}

func validEvent() recordedEvent {
	return recordedEvent{Version: 2, ID: testID, Meeting: "meeting", Occurred: stamp(testNow),
		Type: "meetings.recorded", Manifest: "recordings/meeting/manifest.json"}
}

func TestRecordedRequiresMatchingPublishedEvent(t *testing.T) {
	d := validDesired()
	d.Phase, d.Ended = "ended", ptr(testNow.Add(-time.Second))
	s := validStatus()
	s.State, s.Sequence = "recorded", ptr(uint64(42))

	for _, tc := range []struct {
		name   string
		modify func(*recordedEvent, *nats.RawStreamMsg)
		valid  bool
	}{
		{"published event", func(*recordedEvent, *nats.RawStreamMsg) {}, true},
		{"other sequence", func(_ *recordedEvent, m *nats.RawStreamMsg) { m.Sequence++ }, false},
		{"wrong subject", func(_ *recordedEvent, m *nats.RawStreamMsg) { m.Subject = "meetings.transcribed" }, false},
		{"missing message ID", func(_ *recordedEvent, m *nats.RawStreamMsg) { m.Header = nil }, false},
		{"wrong message ID", func(_ *recordedEvent, m *nats.RawStreamMsg) { m.Header.Set(nats.MsgIdHdr, "other") }, false},
		{"old version", func(e *recordedEvent, _ *nats.RawStreamMsg) { e.Version = 1 }, false},
		{"wrong event type", func(e *recordedEvent, _ *nats.RawStreamMsg) { e.Type = "meetings.media_ready" }, false},
		{"wrong event ID", func(e *recordedEvent, _ *nats.RawStreamMsg) { e.ID = "22345678-1234-4234-8234-123456789abc" }, false},
		{"wrong meeting", func(e *recordedEvent, _ *nats.RawStreamMsg) { e.Meeting = "other" }, false},
		{"foreign manifest", func(e *recordedEvent, _ *nats.RawStreamMsg) { e.Manifest = "recordings/other/manifest.json" }, false},
		{"before end", func(e *recordedEvent, _ *nats.RawStreamMsg) { e.Occurred = stamp(testNow.Add(-2 * time.Second)) }, false},
		{"future event", func(e *recordedEvent, _ *nats.RawStreamMsg) { e.Occurred = stamp(testNow.Add(time.Second)) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event := validEvent()
			message := &nats.RawStreamMsg{Sequence: 42, Subject: "meetings.recorded", Header: nats.Header{}}
			message.Header.Set(nats.MsgIdHdr, testID)
			tc.modify(&event, message)
			message.Data = marshal(t, event)

			c := Controller{js: memoryEvents{message: message}}
			if err := c.verify(context.Background(), s, d, testNow); (err == nil) != tc.valid {
				t.Fatalf("valid=%v, error=%v", tc.valid, err)
			}
		})
	}
}

func TestRecordedRejectsMalformedEvent(t *testing.T) {
	data := string(marshal(t, validEvent()))
	s := validStatus()
	s.State, s.Sequence = "recorded", ptr(uint64(42))
	ended := testNow.Add(-time.Second)

	for _, payload := range []string{
		`null`, `[]`, data + `{}`,
		strings.Replace(data, `"version":2`, `"version":1`, 1),
		strings.Replace(data, `"version":2`, `"version":3`, 1),
		strings.Replace(data, `"version":2`, `"version":2,"scenario":"lecture"`, 1),
		strings.Replace(data, `"version":2`, `"version":2,"version":2`, 1),
		strings.Replace(data, `"version":2`, `"Version":2`, 1),
		strings.Replace(data, `"version":2`, `"version":null`, 1),
		strings.Replace(data, `"version":2,`, ``, 1),
		strings.Replace(data, `"manifest_key":`, `"unknown":`, 1),
		strings.Replace(data, `"manifest_key":"recordings/meeting/manifest.json"`, `"manifest_key":null`, 1),
		strings.Repeat(" ", maxMessage+1),
	} {
		if err := validateEvent([]byte(payload), s, ended, testNow); err == nil {
			t.Fatalf("accepted malformed event: %.128s", payload)
		}
	}
}

func TestUnavailablePublishedEventCannotConfirmRecording(t *testing.T) {
	d := validDesired()
	d.Phase, d.Ended = "ended", ptr(testNow.Add(-time.Second))
	s := validStatus()
	s.State, s.Sequence = "recorded", ptr(uint64(42))

	for _, unavailable := range []error{nats.ErrMsgNotFound, context.DeadlineExceeded, errors.New("connection lost")} {
		c := Controller{js: memoryEvents{err: unavailable}}
		if err := c.verify(context.Background(), s, d, testNow); !errors.Is(err, unavailable) {
			t.Fatalf("unavailable event confirmed: %v", err)
		}
	}
}
