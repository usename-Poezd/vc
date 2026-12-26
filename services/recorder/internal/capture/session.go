package capture

import (
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"dipl/recorder/internal/mux"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/interceptor"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

// Состоянием выбора владеет только цикл Run. Callback-и SDK передают события,
// а каждая reader-горутина единолично владеет своим mux и последовательным IO.
type session struct {
	open Open
	room *lksdk.Room

	events  chan event
	stopped chan struct{}
	drained sync.WaitGroup

	ready  bool
	paused bool

	publications map[*lksdk.RemoteTrackPublication]*candidate
	candidates   []*candidate
	slots        map[string]*candidate
	readers      map[*reader]*candidate
}

type candidate struct {
	pub       *lksdk.RemoteTrackPublication
	subscribe func(bool) error
	pli       func(webrtc.SSRC)

	owner string
	user  string
	name  string
	kind  string

	chosen  bool
	retired bool
	reader  *reader
	pending stream
}

type stream interface {
	Read([]byte) (int, interceptor.Attributes, error)
	SetReadDeadline(time.Time) error
	Codec() webrtc.RTPCodecParameters
	SSRC() webrtc.SSRC
}

type reader struct {
	track stream
	mux   *mux.Writer

	stopping atomic.Bool
	err      error // Читается только после события readerFinished или drained.Wait.
}

func newSession(open Open) *session {
	return &session{
		open:         open,
		events:       make(chan event, 64),
		stopped:      make(chan struct{}),
		publications: make(map[*lksdk.RemoteTrackPublication]*candidate),
		slots:        make(map[string]*candidate),
		readers:      make(map[*reader]*candidate),
	}
}

func trackKind(source livekit.TrackSource) string {
	switch source {
	case livekit.TrackSource_MICROPHONE:
		return "audio"

	case livekit.TrackSource_CAMERA:
		return "video_camera"

	case livekit.TrackSource_SCREEN_SHARE:
		return "video_screen"

	default:
		// Звук демонстрации не дублирует микрофон участника.
		return ""
	}
}

var userID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// Только служебный издатель вправе указать другого автора дорожки.
func author(identity, name, trackName string) (string, string) {
	if edge, ok := strings.CutPrefix(identity, "bridge:"); ok && userID.MatchString(edge) {
		identity, name = trackName, trackName
	}
	if !userID.MatchString(identity) {
		return "", ""
	}
	return identity, name
}

func (s *session) add(pub *lksdk.RemoteTrackPublication, p *lksdk.RemoteParticipant) {
	if s.publications[pub] != nil || s.paused {
		return
	}

	kind := trackKind(pub.Source())
	if kind == "" {
		return
	}

	user, name := author(p.Identity(), p.Name(), pub.Name())
	if user == "" {
		return
	}

	c := &candidate{
		pub:       pub,
		subscribe: pub.SetSubscribed,
		pli:       p.WritePLI,
		owner:     p.SID(),
		user:      user,
		name:      name,
		kind:      kind,
	}

	s.publications[pub] = c
	s.candidates = append(s.candidates, c)
}

func (s *session) refresh() error {
	if !s.ready || s.paused {
		return nil
	}

	// Начальный Join не вызывает OnTrackPublished для уже находящихся в комнате.
	// То же сканирование восстанавливает подписки после полного и быстрого reconnect.
	for _, p := range s.room.GetRemoteParticipants() {
		for _, publication := range p.TrackPublications() {
			if pub, ok := publication.(*lksdk.RemoteTrackPublication); ok {
				s.add(pub, p)
			}
		}
	}

	return s.choose()
}

func (s *session) choose() error {
	if !s.ready || s.paused {
		return nil
	}

	for _, c := range s.candidates {
		if c.chosen || c.retired {
			continue
		}

		if c.kind != "audio" && s.slots[c.kind] != nil {
			continue
		}

		c.chosen = true

		if c.kind != "audio" {
			s.slots[c.kind] = c
		}

		if err := c.subscribe(true); err != nil {
			return ErrDisconnected
		}

		// При быстром reconnect TrackRemote может сохраниться, а callback уже прошёл.
		if c.pub != nil {
			if track := c.pub.TrackRemote(); track != nil {
				if err := s.start(c, track); err != nil {
					return err
				}
			}
		}
	}

	return nil
}

func (s *session) retire(c *candidate) {
	if c == nil || c.retired {
		return
	}

	c.retired = true
	c.pending = nil

	delete(s.publications, c.pub)

	for i, other := range s.candidates {
		if other == c {
			copy(s.candidates[i:], s.candidates[i+1:])
			s.candidates[len(s.candidates)-1] = nil
			s.candidates = s.candidates[:len(s.candidates)-1]
			break
		}
	}

	if c.reader != nil {
		c.reader.stop()
	} else {
		s.release(c)
	}
}

func (s *session) release(c *candidate) {
	if s.slots[c.kind] == c {
		delete(s.slots, c.kind)
	}
}

func (s *session) start(c *candidate, track stream) error {
	if c.retired || !c.chosen || s.paused {
		return nil
	}

	if c.reader != nil {
		if c.reader.track != track {
			// Republish может опередить завершение старого reader-а с тем же publication.
			c.pending = track
			c.reader.stop()
		}

		return nil
	}

	codec := track.Codec()
	expected := webrtc.MimeTypeVP9
	if c.kind == "audio" {
		expected = webrtc.MimeTypeOpus
	}

	if !strings.EqualFold(codec.MimeType, expected) {
		return fmt.Errorf("recorder: unsupported codec for %s", c.kind)
	}

	// Старый reader уже дренирован; повторно используемый TrackRemote больше не прерываем.
	if err := track.SetReadDeadline(time.Time{}); err != nil {
		return ErrDisconnected
	}

	r := &reader{track: track}
	r.mux = mux.New(c.kind, func(first time.Time) (io.WriteCloser, error) {
		return s.open(c.user, c.name, c.kind, first)
	}, func() { c.pli(track.SSRC()) })

	c.reader = r
	s.readers[r] = c
	s.drained.Add(1)

	go func() {
		defer s.drained.Done()

		r.run()
		s.send(event{kind: readerFinished, reader: r})
	}()

	return nil
}

func (s *session) handle(e event) error {
	switch e.kind {
	case published:
		s.add(e.pub, e.participant)

	case unpublished:
		s.retire(s.publications[e.pub])

	case subscribed:
		if c := s.publications[e.pub]; c != nil {
			if err := s.start(c, e.track); err != nil {
				return err
			}
		}

	case unsubscribed:
		if c := s.publications[e.pub]; c != nil && c.reader != nil && c.reader.track == e.track && c.pending == nil {
			s.retire(c)
		}

	case participantLeft:
		for i := 0; i < len(s.candidates); {
			c := s.candidates[i]
			if c.owner == e.participant.SID() {
				s.retire(c)
			} else {
				i++
			}
		}

	case reconnecting:
		s.paused = true
		s.ready = false

		for len(s.candidates) != 0 {
			s.retire(s.candidates[0])
		}

	case reconnected:
		s.ready = true
		return s.resume()

	case disconnected, subscriptionFailed:
		return ErrDisconnected

	case readerFinished:
		return s.finished(e.reader)
	}

	return s.choose()
}

func (s *session) resume() error {
	// Даже аудио не должно иметь двух reader-ов одного TrackRemote после resume.
	if s.paused && s.ready && len(s.readers) == 0 {
		s.paused = false
		return s.refresh()
	}

	return nil
}

func (s *session) finished(r *reader) error {
	c := s.readers[r]
	delete(s.readers, r)
	c.reader = nil

	if r.err != nil {
		return r.err
	}

	if c.pending != nil && !c.retired {
		track := c.pending
		c.pending = nil
		return s.start(c, track)
	}

	if !c.retired {
		// EOF бывает при уходе до callback-а. Освобождаем слот и уже опубликованным
		// кандидатам, не ожидая нового OnTrackPublished.
		if err := c.subscribe(false); err != nil {
			return ErrDisconnected
		}

		s.retire(c)
	}

	s.release(c)

	if err := s.resume(); err != nil {
		return err
	}

	return s.choose()
}

func (r *reader) stop() {
	if !r.stopping.Swap(true) {
		// Если поток уже удалён из receiver-а, Read сам вернёт EOF.
		_ = r.track.SetReadDeadline(time.Now())
	}
}

func (r *reader) run() {
	// Стандартный receiveMTU Pion. Push синхронно потребляет данные
	// или копирует их в reorder-очередь до следующего чтения.
	var buf [1500]byte
	var pkt rtp.Packet
	for !r.stopping.Load() {
		n, _, err := r.track.Read(buf[:])
		if err == nil {
			err = pkt.Unmarshal(buf[:n])
		}
		received := time.Now().UTC()

		if err != nil {
			if !r.stopping.Load() && !errors.Is(err, io.EOF) {
				r.err = ErrDisconnected
			}

			break
		}

		if r.stopping.Load() {
			break
		}

		if err := r.mux.Push(&pkt, received); err != nil {
			r.err = fmt.Errorf("recorder: write media: %w", err)
			break
		}
	}

	// Только reader закрывает mux: Push, дренаж пакетов и Close никогда не гоняются.
	if err := r.mux.Close(); err != nil {
		r.err = fmt.Errorf("recorder: finish media: %w", err)
	}
}
