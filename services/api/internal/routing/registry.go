package routing

import (
	"context"
	"sync"
	"time"

	"dipl/api/internal/identifier"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type routeStore interface {
	Get(context.Context, string) (jetstream.KeyValueEntry, error)
	Create(context.Context, string, []byte, ...jetstream.KVCreateOpt) (uint64, error)
	Update(context.Context, string, []byte, uint64) (uint64, error)
}

type nodeRecord struct {
	snapshot
	created time.Time
}

type statusRecord struct {
	bridgeStatus
	epoch uint64
}

// Router поддерживает реестр узлов и принимает статусы Bridge через Core NATS.
// Соединение принадлежит вызывающему коду: отмена контекста New освобождает
// только наблюдение, обработчик событий и подписку этого маршрутизатора.
type Router struct {
	ctx     context.Context
	roles   map[string]string
	nodesKV jetstream.KeyValue
	routes  routeStore

	now        func() time.Time
	connected  func() bool
	reconnects func() uint64

	mu        sync.RWMutex
	nodes     map[string]nodeRecord
	revisions map[string]uint64
	statuses  map[string]statusRecord
	epoch     uint64
	synced    bool
}

// New дожидается полного начального снимка KV; контекст задаёт срок жизни маршрутизатора.
func New(ctx context.Context, nc *nats.Conn, roles map[string]string) (*Router, error) {
	if nc == nil || !nc.IsConnected() || ctx.Err() != nil {
		return nil, errUnavailable
	}

	copied := make(map[string]string, len(roles))
	for id, role := range roles {
		if !identifier.Valid(id) || (role != "origin" && role != "edge") {
			return nil, errUnavailable
		}
		copied[id] = role
	}

	js, err := jetstream.New(nc)
	if err != nil {
		return nil, errUnavailable
	}

	setupCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	nodes, err := js.KeyValue(setupCtx, "nodes")
	if err != nil {
		return nil, errUnavailable
	}

	routes, err := js.KeyValue(setupCtx, "room_routes")
	if err != nil {
		return nil, errUnavailable
	}

	lifetime, stop := context.WithCancel(ctx)
	r := &Router{
		ctx:        lifetime,
		roles:      copied,
		nodesKV:    nodes,
		routes:     routes,
		now:        time.Now,
		connected:  nc.IsConnected,
		reconnects: func() uint64 { return nc.Stats().Reconnects },

		nodes:     make(map[string]nodeRecord),
		revisions: make(map[string]uint64),
		statuses:  make(map[string]statusRecord),
	}

	events := nc.StatusChanged(nats.CONNECTED, nats.RECONNECTING, nats.DISCONNECTED, nats.CLOSED)
	subscription, err := nc.Subscribe("bridge.*.status", r.handleStatus)
	if err != nil {
		nc.RemoveStatusListener(events)
		stop()
		return nil, errUnavailable
	}

	if nc.FlushWithContext(setupCtx) != nil {
		_ = subscription.Unsubscribe()
		nc.RemoveStatusListener(events)
		stop()
		return nil, errUnavailable
	}

	watcher, err := nodes.Watch(lifetime, "nodes.*")
	if err != nil {
		_ = subscription.Unsubscribe()
		nc.RemoveStatusListener(events)
		stop()
		return nil, errUnavailable
	}

	ready := make(chan struct{})
	go func() {
		defer stop()
		defer subscription.Unsubscribe()
		defer nc.RemoveStatusListener(events)
		r.watch(watcher, events, ready)
	}()

	select {
	case <-ready:
		return r, nil
	case <-setupCtx.Done():
		stop()
		return nil, errUnavailable
	case <-lifetime.Done():
		return nil, errUnavailable
	}
}
