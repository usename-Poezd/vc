package recording

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func (s *checkpoint) manifest() ([]byte, error) {
	m := manifest{
		Meeting: s.Meeting, Scenario: s.Scenario, Started: s.Started,
		Duration: s.Stopped.Sub(s.Started).Milliseconds(), Tracks: make([]track, 0, len(s.Segments)),
	}

	for _, part := range s.Segments {
		if !part.Closed || !part.Uploaded || part.Track.Offset > m.Duration {
			return nil, errors.New("неподтверждённая или несогласованная дорожка")
		}
		m.Tracks = append(m.Tracks, part.Track)
	}

	slices.SortStableFunc(m.Tracks, func(a, b track) int { return cmp.Compare(a.Offset, b.Offset) })
	return json.Marshal(m)
}

// Вызов только после завершения всех обработчиков и Multipart Upload.
// PublishedAt одновременно служит отметкой успешного PutObject и фиксирует
// неизменяемое тело события до первой попытки его публикации.
func (j *job) finish() error {
	s := &j.state
	key := s.Meeting + "/manifest.json"
	if s.PublishedAt.IsZero() {
		data, err := s.manifest()
		if err != nil {
			return err
		}

		err = j.retry("manifest", func() error {
			return j.server.store.Manifest(j.ctx, key, data)
		})
		if err != nil {
			return err
		}

		s.PublishedAt = time.Now().UTC()
		if err := j.save(); err != nil {
			return err
		}
	}

	data, err := json.Marshal(event{
		Version: 1, Type: "meetings.recorded", ID: s.ID, Meeting: s.Meeting,
		Scenario: s.Scenario, Occurred: s.PublishedAt, Key: "recordings/" + key,
	})
	if err != nil {
		return err
	}

	err = j.retry("meetings.recorded", func() error {
		ctx, cancel := context.WithTimeout(j.ctx, 3*time.Second)
		defer cancel()

		ack, err := j.server.js.Publish(ctx, "meetings.recorded", data,
			jetstream.WithMsgID(s.ID), jetstream.WithExpectStream("MEETINGS"), jetstream.WithRetryAttempts(0))
		if err != nil {
			return err
		}
		s.Seq = ack.Sequence
		return nil
	})
	if err != nil {
		return err
	}

	// После PubAck для ответа на дубликаты достаточно квитанции без ПДн.
	s.Segments = nil
	if err := j.save(); err != nil {
		return err
	}
	slog.Info("запись сохранена", "meeting_id", s.Meeting, "event_id", s.ID, "stream_seq", s.Seq)
	j.notify("recorded")
	return nil
}

func (j *job) notify(state string) {
	data, err := json.Marshal(status{
		identity: j.state.identity, Version: 1, State: state,
		Observed: time.Now().UTC(), Seq: j.state.Seq,
	})
	if err == nil {
		err = j.server.nc.Publish("recorder."+j.state.Node+".status", data)
	}
	if err != nil {
		slog.Warn("статус записи не доставлен", "meeting_id", j.state.Meeting, "state", state)
	}
}
