// Package bridge описывает подключение одной конференции к двум LiveKit.
// Пересылка RTP, mute и запросы ключевых кадров. Управление слоями SVC не реализовано.
// Патчи server-sdk-go v2.20.1 из patches применяет bridge-go.sh. Pion без изменений.
package bridge

import (
	"context"
	"errors"
	"sync"
	"time"

	"dipl/bridge/pkg/metrics"

	lksdk "github.com/livekit/server-sdk-go/v2"
	"golang.org/x/sync/errgroup"
)

// Session принадлежит одной горутине. Она вызывает Connect и Close по одному разу.
// Из других горутин сессию останавливают отменой родительского контекста.
type Session struct {
	ctx    context.Context
	cancel context.CancelCauseFunc

	writers sync.WaitGroup

	local   *Connection
	remote  *Connection
	routing RoutingTable
}

// NewSession принимает контекст связи, а не отдельного gRPC-запроса Start.
func NewSession(parent context.Context) *Session {
	ctx, cancel := context.WithCancelCause(parent)
	return &Session{
		ctx: ctx, cancel: cancel,
		local:  &Connection{ready: make(chan struct{}), send: make(chan []byte, controlQueueSize)},
		remote: &Connection{ready: make(chan struct{}), send: make(chan []byte, controlQueueSize)},
		routing: RoutingTable{
			routes: make(map[*lksdk.RemoteTrackPublication]*Route),
		},
	}
}

// Done сигнализирует об остановке сессии, но не о завершении Close.
func (s *Session) Done() <-chan struct{} {
	return s.ctx.Done()
}

// Err возвращает причину остановки сессии или nil, пока она работает.
func (s *Session) Err() error {
	return context.Cause(s.ctx)
}

// Успех Connect означает готовность обоих транспортов.
// Начало RTP и синхронизация участников не входят в условие CONNECTED.
// traffic учитывает только remote; nil отключает учёт трафика.
func (s *Session) Connect(localURL, localToken, remoteURL, remoteToken string, traffic *metrics.Traffic) error {
	if err := s.Err(); err != nil {
		return err
	}

	// Таймаут из clean-upstream ограничивает только запуск.
	startup, cancel := context.WithTimeout(s.ctx, 20*time.Second)
	defer cancel()
	g, ctx := errgroup.WithContext(startup)
	g.Go(func() error {
		return s.local.Connect(ctx, localURL, localToken, s.remote, s, nil)
	})
	g.Go(func() error {
		return s.remote.Connect(ctx, remoteURL, remoteToken, s.local, s, traffic)
	})

	err := g.Wait()
	if err == nil {
		err = context.Cause(startup)
	}
	if err != nil {
		s.cancel(err)
		return s.Err()
	}

	// Обе стороны готовы. Только эти две горутины вызывают Send.
	for _, c := range []*Connection{s.local, s.remote} {
		dc := c.dc
		s.writers.Go(func() {
			for s.ctx.Err() == nil {
				select {
				case <-s.ctx.Done():
					return
				case data := <-c.send:
					// Очередь Go и внутренний буфер SCTP ограничены независимо.
					if dc.BufferedAmount() > maxBufferedBytes-uint64(len(data)) {
						s.cancel(errors.New("control send buffer full"))
						return
					}
					if err := dc.Send(data); err != nil {
						s.cancel(err)
						return
					}
				}
			}
		})
	}

	return nil
}

// Close вызывает владелец после возврата Connect, в том числе при ошибке.
func (s *Session) Close() {
	s.cancel(context.Canceled)

	// Отмена выше разбудит WaitReady и прервёт чтение RTP. Больше не
	// принимаем маршруты и оставляем Room живыми до конца UnpublishTrack.
	s.routing.mu.Lock()
	s.routing.routes = nil
	s.routing.mu.Unlock()
	s.routing.workers.Wait()

	for _, c := range []*Connection{s.local, s.remote} {
		if c.dc != nil {
			_ = c.dc.Close()
		}
		if c.room != nil {
			c.room.Disconnect()
			<-c.room.Done()
		}
	}

	// Каналы send не закрываем: запоздалый OnMessage не должен вызвать panic.
	s.writers.Wait()
}
