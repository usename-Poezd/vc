// Package capture записывает выбранные RTP-дорожки локального LiveKit Origin.
package capture

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"github.com/livekit/protocol/logger"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
)

// ErrDisconnected обозначает сбой соединения с SFU; вызывающий код может подключиться заново.
var ErrDisconnected = errors.New("recorder: SFU disconnected")

// Open открывает последовательный сегмент. first — время получения первого пригодного пакета.
// Владельцем возвращённого writer становится mux, включая его закрытие.
type Open func(user, name, kind string, first time.Time) (io.WriteCloser, error)

var quietSDK sync.Once

// Run подключается скрытым подписчиком с выданным API токеном и дренирует запись перед возвратом.
// Отмена контекста штатна; ошибки записи и завершения сегментов не скрываются отменой.
func Run(ctx context.Context, url, token string, open Open, connected func()) (result error) {
	if ctx.Err() != nil {
		return nil
	}

	if open == nil {
		return errors.New("recorder: capture requires a segment opener")
	}

	// SDK пишет идентификаторы участников и содержимое сигналинга даже на обычных уровнях.
	// Глобальный logger нужен также внутреннему Pion logger factory; меняем его только раз.
	quietSDK.Do(func() {
		lksdk.SetLogger(logger.LogRLogger(logr.Discard()))
	})

	s := newSession(open)
	room := lksdk.NewRoom(s.callbacks())
	s.room = room

	joined := make(chan error, 1)
	disconnected := make(chan struct{})

	// JoinWithToken в SDK не принимает context. Только эта горутина владеет Disconnect,
	// поэтому отмена во время handshake не гоняется с инициализацией транспорта.
	go func() {
		err := room.JoinWithToken(url, token,
			lksdk.WithAutoSubscribe(false),
			lksdk.WithDisableRegionDiscovery(),
		)
		joined <- err

		<-s.stopped
		room.Disconnect()
		close(disconnected)
	}()

	joinFinished := false
	defer func() {
		close(s.stopped)

		for r := range s.readers {
			r.stop()
		}

		// При отмене незавершённого Join его владелец сам отключит позднее соединение.
		if joinFinished {
			<-disconnected
		}

		s.drained.Wait()

		// Ошибка записи важнее обрыва сети: повторный Join не исправит
		// частично записанный файл, его нельзя включать в манифест.
		for r := range s.readers {
			if r.err != nil && !errors.Is(r.err, ErrDisconnected) {
				result = r.err
				break
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return nil

		case err := <-joined:
			joinFinished = true
			joined = nil

			if ctx.Err() != nil {
				return nil
			}

			if err != nil {
				// Ошибка SDK может содержать URL, JWT или ответ сервера; наружу её не отдаём.
				return ErrDisconnected
			}

			s.ready = true

			if connected != nil {
				connected()
			}

			if err := s.refresh(); err != nil {
				return err
			}

		case event := <-s.events:
			if err := s.handle(event); err != nil {
				return err
			}
		}
	}
}

type eventKind uint8

const (
	published eventKind = iota
	unpublished
	subscribed
	unsubscribed
	participantLeft
	reconnecting
	reconnected
	disconnected
	subscriptionFailed
	readerFinished
)

type event struct {
	kind eventKind

	pub         *lksdk.RemoteTrackPublication
	participant *lksdk.RemoteParticipant
	track       *webrtc.TrackRemote
	reader      *reader
}

func (s *session) send(e event) {
	select {
	case s.events <- e:
	case <-s.stopped:
	}
}

func (s *session) callbacks() *lksdk.RoomCallback {
	return &lksdk.RoomCallback{
		ParticipantCallback: lksdk.ParticipantCallback{
			OnTrackPublished: func(pub *lksdk.RemoteTrackPublication, p *lksdk.RemoteParticipant) {
				s.send(event{kind: published, pub: pub, participant: p})
			},
			OnTrackUnpublished: func(pub *lksdk.RemoteTrackPublication, p *lksdk.RemoteParticipant) {
				s.send(event{kind: unpublished, pub: pub})
			},
			OnTrackSubscribed: func(track *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, p *lksdk.RemoteParticipant) {
				s.send(event{kind: subscribed, pub: pub, track: track})
			},
			OnTrackUnsubscribed: func(track *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, p *lksdk.RemoteParticipant) {
				s.send(event{kind: unsubscribed, pub: pub, track: track})
			},
			OnTrackSubscriptionFailed: func(sid string, p *lksdk.RemoteParticipant) {
				s.send(event{kind: subscriptionFailed})
			},
		},
		OnParticipantDisconnected: func(p *lksdk.RemoteParticipant) {
			s.send(event{kind: participantLeft, participant: p})
		},
		OnReconnecting: func() { s.send(event{kind: reconnecting}) },
		OnReconnected:  func() { s.send(event{kind: reconnected}) },
		OnDisconnected: func() { s.send(event{kind: disconnected}) },
	}
}
