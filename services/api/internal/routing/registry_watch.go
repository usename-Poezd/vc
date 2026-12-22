package routing

import (
	"time"

	"dipl/api/internal/identifier"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// applyNode сохраняет ревизии удалений, чтобы запоздавший Put не восстановил узел.
// Некорректный новый снимок тоже удаляет предыдущее достоверное значение.
func (r *Router) applyNode(pool map[string]nodeRecord, revisions map[string]uint64, entry jetstream.KeyValueEntry) {
	key := entry.Key()
	if len(key) <= len("nodes.") || key[:len("nodes.")] != "nodes." {
		return
	}

	id := key[len("nodes."):]
	if !identifier.Valid(id) || r.roles[id] == "" || entry.Revision() <= revisions[id] {
		return
	}

	revisions[id] = entry.Revision()
	delete(pool, id)
	if entry.Operation() != jetstream.KeyValuePut {
		return
	}

	n, err := parseSnapshot(entry.Value(), id, r.roles[id])
	if err != nil {
		return
	}

	pool[id] = nodeRecord{snapshot: n, created: entry.Created()}
}

func (r *Router) watch(initial jetstream.KeyWatcher, events chan nats.Status, ready chan struct{}) {
	watcher := initial
	defer func() {
		if watcher != nil {
			_ = watcher.Stop()
		}
	}()

	// У KeyWatcher нет канала ошибок. Заменяем затихшее наблюдение только тогда,
	// когда все его данные уже могли устареть, а не между штатными обновлениями.
	refresh := time.NewTicker(time.Second)
	defer refresh.Stop()
	retry := time.NewTicker(250 * time.Millisecond)
	defer retry.Stop()

	var updates <-chan jetstream.KeyValueEntry
	var pool map[string]nodeRecord
	var revisions map[string]uint64
	var epoch uint64
	var loading bool
	var lastUpdate time.Time

	begin := func() {
		updates = watcher.Updates()
		pool = make(map[string]nodeRecord)
		revisions = make(map[string]uint64)
		epoch = r.reconnects()
		loading = true
		lastUpdate = r.now()
	}
	begin()

	reset := func() {
		if watcher != nil {
			_ = watcher.Stop()
			watcher = nil
		}
		updates = nil

		r.mu.Lock()
		r.synced = false
		r.mu.Unlock()
	}

	for {
		select {
		case <-r.ctx.Done():
			return

		case event := <-events:
			if event == nats.CLOSED {
				return
			}

			r.mu.Lock()
			r.synced = false
			clear(r.statuses)
			r.mu.Unlock()
			reset()

		case <-refresh.C:
			now := r.now()
			if watcher != nil && now.Sub(lastUpdate) >= freshness {
				reset()
			}
			r.expireStatuses(now)

		case <-retry.C:
			if watcher != nil || !r.connected() {
				continue
			}

			// Этот контекст управляет и подпиской: отмена временного контекста
			// после возврата Watch сразу закрыла бы новое наблюдение.
			next, err := r.nodesKV.Watch(r.ctx, "nodes.*")
			if err != nil {
				continue
			}

			watcher = next
			begin()

		case entry, ok := <-updates:
			if !ok {
				reset()
				continue
			}
			if epoch != r.reconnects() || !r.connected() {
				reset()
				continue
			}

			lastUpdate = r.now()

			// До маркера nil накапливаем снимок отдельно и публикуем его целиком.
			if entry == nil {
				if !loading {
					continue
				}

				r.mu.Lock()
				r.nodes = pool
				r.revisions = revisions
				r.epoch = epoch
				r.synced = true
				r.mu.Unlock()

				loading = false
				if ready != nil {
					close(ready)
					ready = nil
				}
			} else if loading {
				r.applyNode(pool, revisions, entry)
			} else {
				r.mu.Lock()
				r.applyNode(r.nodes, r.revisions, entry)
				r.mu.Unlock()
			}
		}
	}
}
