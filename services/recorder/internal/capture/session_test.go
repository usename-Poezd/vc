package capture

import (
	"bytes"
	"io"
	"slices"
	"testing"
	"time"

	"dipl/recorder/internal/mux"

	"github.com/pion/interceptor"
	"github.com/pion/rtp"
)

type audioInput struct {
	stream
	seq []uint16
}

func (in *audioInput) Read(buf []byte) (int, interceptor.Attributes, error) {
	if len(in.seq) == 0 {
		return 0, nil, io.EOF
	}
	seq := in.seq[0]
	in.seq = in.seq[1:]
	p := rtp.Packet{
		Header:  rtp.Header{Version: 2, SequenceNumber: seq, Timestamp: uint32(seq) * 960},
		Payload: []byte{0xf8, 0xff, byte(seq)},
	}
	n, err := p.MarshalTo(buf)
	return n, nil, err
}

type audioOutput struct{ bytes.Buffer }

func (*audioOutput) Close() error { return nil }

func TestReaderPreservesQueuedOpusAcrossReads(t *testing.T) {
	var out audioOutput
	r := reader{
		track: &audioInput{seq: []uint16{1, 3, 2}},
		mux:   mux.New("audio", func(time.Time) (io.WriteCloser, error) { return &out, nil }, nil),
	}
	r.run()
	if r.err != nil {
		t.Fatal(r.err)
	}
	data := out.Bytes()
	for _, seq := range []byte{1, 2, 3} {
		_, rest, found := bytes.Cut(data, []byte{0xf8, 0xff, seq})
		if !found {
			t.Fatalf("missing or reordered Opus payload %d", seq)
		}
		data = rest
	}
}

func TestEdgeTracksKeepOriginalAuthor(t *testing.T) {
	for _, tc := range []struct{ publisher, track, want string }{
		{"bridge:edge-1", "alice", "alice"},
		{"bridge:edge-1", "bob", "bob"},
		{"alice", "bob", "alice"},
		{"bridge:edge-1", "bridge:edge-2", ""},
		{"audio:slots", "slot:1", ""},
	} {
		user, _ := author(tc.publisher, "", tc.track)
		if user != tc.want {
			t.Errorf("%s track %s: got %q, want %q", tc.publisher, tc.track, user, tc.want)
		}
	}
}

func TestVideoSlotPassesToWaitingPublication(t *testing.T) {
	s := newSession(nil)
	s.ready = true
	var subscribed []string
	add := func(user, kind string) *candidate {
		c := &candidate{user: user, kind: kind, subscribe: func(on bool) error {
			if on {
				subscribed = append(subscribed, user+":"+kind)
			}
			return nil
		}}
		s.candidates = append(s.candidates, c)
		return c
	}

	first := add("one", "video_camera")
	add("two", "video_camera")
	add("two", "video_screen")
	add("one", "audio")
	add("two", "audio")
	if err := s.choose(); err != nil {
		t.Fatal(err)
	}

	want := []string{"one:video_camera", "two:video_screen", "one:audio", "two:audio"}
	if !slices.Equal(subscribed, want) {
		t.Fatalf("конкурирующая камера или потерянный канал: %v", subscribed)
	}

	s.retire(first)
	if err := s.choose(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(subscribed, append(want, "two:video_camera")) {
		t.Fatalf("неверная смена источника: %v", subscribed)
	}
}
