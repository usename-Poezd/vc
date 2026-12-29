package rtc

import "time"

// Цикл передаёт канал call одному отправителю и подтверждает выполнение
// его функции до следующего события. Поэтому Close не прерывает принятую работу.
func (r *room) dispatch(apply func()) bool {
	e, ok := <-r.events
	if !ok {
		return false
	}
	call := e.data.(chan func())
	call <- apply
	<-call
	return true
}

func (r *room) run(interval time.Duration) {
	var ticks <-chan time.Time
	if interval > 0 {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		ticks = ticker.C
	}
	call := make(chan func())
	for {
		select {
		case r.events <- event{data: call}:
			apply := <-call
			if apply == nil {
				r.shutdown()
				close(r.events)
				close(call)
				return
			}
			apply()
			call <- nil
		case <-ticks:
			r.rebuild(time.Now())
		}
	}
}

func (r *room) Close() {
	r.dispatch(nil)
}
