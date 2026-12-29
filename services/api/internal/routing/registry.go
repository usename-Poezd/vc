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
	ctx       context.Context
	resources map[string]Resource
	nodesKV   jetstream.KeyValue
	routes    routeStore

	now        func() time.Time
	connected  func() bool
	reconnects func() uint64

	mu        sync.RWMutex
	nodes     map[string]nodeRecord
	revisions map[string]uint64
	statuses  map[string]statusRecord
	attempts  map[string]bridgeAttempt
	probe     func(context.Context, route, edge) (bridgeStatus, error)
	epoch     uint64
	synced    bool
}

// Resource возвращает адреса из доверенной конфигурации, не из телеметрии.
func (r *Router) Resource(id string) (Resource, bool) {
	resource, ok := r.resources[id]
	return resource, ok
}

// Resources возвращает независимую копию доверенного реестра.
func (r *Router) Resources() map[string]Resource {
	resources := make(map[string]Resource, len(r.resources))
	for id, resource := range r.resources {
		resources[id] = resource
	}
	return resources
}

// RecorderNode отделяет размещение записи от назначения корня.
func (r *Router) RecorderNode(root string) string {
	if resource, ok := r.resources[root]; ok && resource.Recorder {
		return root
	}
	return ""
}

// New дожидается полного начального снимка KV; контекст задаёт срок жизни маршрутизатора.
func New(ctx context.Context, nc *nats.Conn, resources map[string]Resource) (*Router, error) {
	if nc == nil || !nc.IsConnected() || ctx.Err() != nil || len(resources) == 0 {
		return nil, errUnavailable
	}

	copied := make(map[string]Resource, len(resources))
	for id, resource := range resources {
		if !identifier.Valid(id) || resource.ID != id || !validResource(resource) {
			return nil, errUnavailable
		}
		copied[id] = resource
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
		resources:  copied,
		nodesKV:    nodes,
		routes:     routes,
		now:        time.Now,
		connected:  nc.IsConnected,
		reconnects: func() uint64 { return nc.Stats().Reconnects },

		nodes:     make(map[string]nodeRecord),
		revisions: make(map[string]uint64),
		statuses:  make(map[string]statusRecord),
		// До подключения подписывающего controller назначения на Edge закрыты.
		probe: func(context.Context, route, edge) (bridgeStatus, error) {
			return bridgeStatus{}, errUnavailable
		},
	}

	events := nc.StatusChanged(nats.CONNECTED, nats.RECONNECTING, nats.DISCONNECTED, nats.CLOSED)
	var subscriptions []*nats.Subscription
	unsubscribe := func() {
		for _, sub := range subscriptions {
			_ = sub.Unsubscribe()
		}
	}
	for id := range copied {
		sub, err := nc.Subscribe("bridge."+id+".status", r.handleStatus)
		if err != nil {
			unsubscribe()
			nc.RemoveStatusListener(events)
			stop()
			return nil, errUnavailable
		}
		subscriptions = append(subscriptions, sub)
	}

	if nc.FlushWithContext(setupCtx) != nil {
		unsubscribe()
		nc.RemoveStatusListener(events)
		stop()
		return nil, errUnavailable
	}

	watcher, err := nodes.Watch(lifetime, "nodes.*")
	if err != nil {
		unsubscribe()
		nc.RemoveStatusListener(events)
		stop()
		return nil, errUnavailable
	}

	ready := make(chan struct{})
	go func() {
		defer stop()
		defer unsubscribe()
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
