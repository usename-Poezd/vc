package routing

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"strings"
	"sync"
	"time"

	"dipl/api/internal/identifier"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type bridgeMeetings interface {
	pending(context.Context, []string) ([]string, error)
	locked(context.Context, string, func(bool) (route, error)) (route, bool, error)
}

type bridgeSQL struct{ db *pgxpool.Pool }

func (s bridgeSQL) pending(ctx context.Context, stopping []string) ([]string, error) {
	rows, err := s.db.Query(ctx, `SELECT meeting_id FROM meetings WHERE meeting_state = 'live'
		OR (meeting_state IN ('ended', 'cancelled') AND meeting_id = ANY($1::text[])) ORDER BY meeting_id`, stopping)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (s bridgeSQL) locked(ctx context.Context, meeting string, reconcile func(bool) (route, error)) (route, bool, error) {
	tx, err := s.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return route{}, false, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()

	var state string
	if err := tx.QueryRow(ctx, `SELECT meeting_state FROM meetings WHERE meeting_id = $1 FOR UPDATE`, meeting).Scan(&state); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return route{}, false, nil
		}
		return route{}, false, err
	}
	if state != "live" && state != "ended" && state != "cancelled" {
		return route{}, false, nil
	}
	live := state == "live"
	v, err := reconcile(live)
	if err != nil {
		return route{}, false, err
	}
	if v.Meeting != "" {
		// Даже MR без единого человеческого входа может уже содержать комнату Bridge.
		// Фиксируем все назначения под той же блокировкой, что и end, ДО отправки.
		destinations := make([]string, 1, len(v.Edges)+1)
		destinations[0] = v.Root
		for _, e := range v.Edges {
			destinations = append(destinations, e.Node)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO meeting_lifecycle_deliveries (meeting_id,node_id,pending)
			SELECT $1, node_id, $3 FROM unnest($2::text[]) AS assigned(node_id) ON CONFLICT DO NOTHING`,
			meeting, destinations, !live); err != nil {
			return route{}, false, err
		}
	}
	// После commit concurrent end уже видит каждый MR. Его терминальный fence
	// защищает и от команды start, доставленной после завершения этой транзакции.
	if err := tx.Commit(ctx); err != nil {
		return route{}, false, err
	}
	return v, live, nil
}

// BridgeController согласует долговечные SQL/KV intent с недолговечным Core NATS.
// Готовность остаётся обязанностью Router и не выводится из успешной публикации.
type BridgeController struct {
	ctx     context.Context
	cancel  context.CancelFunc
	once    sync.Once
	wg      sync.WaitGroup
	router  *Router
	store   bridgeMeetings
	sign    BridgeSigner
	publish func(context.Context, string, []byte) error

	mu       sync.Mutex
	stopping map[string]bool
}

// NewBridgeController восстанавливает незавершённые stop из KV, в том числе
// если API был выключен между end в SQL и отправкой команды мосту.
func NewBridgeController(parent context.Context, db *pgxpool.Pool, nc *nats.Conn, router *Router,
	sign BridgeSigner) (*BridgeController, error) {
	if db == nil || nc == nil || router == nil || sign == nil || parent.Err() != nil {
		return nil, errUnavailable
	}
	routes, ok := router.routes.(jetstream.KeyValue)
	if !ok {
		return nil, errUnavailable
	}
	ctx, cancel := context.WithCancel(parent)
	watcher, err := routes.Watch(ctx, "rooms.*")
	if err != nil {
		cancel()
		return nil, errUnavailable
	}
	c := &BridgeController{ctx: ctx, cancel: cancel, router: router, store: bridgeSQL{db},
		sign: sign, stopping: make(map[string]bool),
		publish: func(ctx context.Context, subject string, data []byte) error {
			if !nc.IsConnected() {
				return errUnavailable
			}
			if err := nc.Publish(subject, data); err != nil {
				return err
			}
			return nc.FlushWithContext(ctx)
		},
	}
	initial, stopInitial := context.WithTimeout(ctx, 5*time.Second)
	defer stopInitial()
	for {
		select {
		case entry, open := <-watcher.Updates():
			if !open {
				cancel()
				_ = watcher.Stop()
				return nil, errUnavailable
			}
			if entry == nil {
				router.mu.Lock()
				router.probe = func(ctx context.Context, v route, e edge) (bridgeStatus, error) {
					cmd, err := c.command(v, e, true, router.now())
					if err != nil {
						return bridgeStatus{}, err
					}
					data, err := json.Marshal(cmd)
					if err != nil {
						return bridgeStatus{}, err
					}
					reply, err := nc.RequestWithContext(ctx, "bridge."+e.Node+".cmd", data)
					if err != nil {
						return bridgeStatus{}, err
					}
					return parseStatus(reply.Data, "bridge."+e.Node+".status", router.resources, router.now())
				}
				router.mu.Unlock()
				c.wg.Add(2)
				go c.watchRoutes(routes, watcher)
				go c.loop()
				return c, nil
			}
			c.trackRoute(entry)
		case <-initial.Done():
			cancel()
			_ = watcher.Stop()
			return nil, errUnavailable
		}
	}
}

// Close освобождает SQL-операции до закрытия пула вызывающим кодом.
func (c *BridgeController) Close() {
	c.once.Do(func() {
		c.cancel()
		c.wg.Wait()
	})
}

func (c *BridgeController) trackRoute(entry jetstream.KeyValueEntry) {
	meeting, found := strings.CutPrefix(entry.Key(), "rooms.")
	if !found || !identifier.Valid(meeting) {
		return
	}
	pending := false
	if entry.Operation() == jetstream.KeyValuePut {
		v, err := parseRoute(entry.Value(), meeting, c.router.resources)
		if err != nil {
			return
		}
		for _, e := range v.Edges {
			if e.State != "stopped" || e.Instance == "" {
				pending = true
				break
			}
		}
	}
	c.mu.Lock()
	if pending {
		c.stopping[meeting] = true
	} else {
		delete(c.stopping, meeting)
	}
	c.mu.Unlock()
}

func (c *BridgeController) watchRoutes(routes jetstream.KeyValue, watcher jetstream.KeyWatcher) {
	defer c.wg.Done()
	defer func() {
		if watcher != nil {
			_ = watcher.Stop()
		}
	}()
	retry := time.NewTicker(time.Second)
	defer retry.Stop()
	for {
		if watcher == nil {
			select {
			case <-c.ctx.Done():
				return
			case <-retry.C:
				watcher, _ = routes.Watch(c.ctx, "rooms.*")
			}
			continue
		}
		select {
		case <-c.ctx.Done():
			return
		case entry, open := <-watcher.Updates():
			if !open {
				_ = watcher.Stop()
				watcher = nil
			} else if entry != nil {
				c.trackRoute(entry)
			}
		}
	}
}

func (c *BridgeController) loop() {
	defer c.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		if c.ctx.Err() != nil {
			return
		}
		if c.router.connected() {
			if err := c.reconcile(c.ctx); err != nil && c.ctx.Err() == nil {
				// Ни команды, ни ошибки подписи/транспорта с JWT сюда не попадают.
				log.Print("bridge: cannot reconcile desired state")
			}
		}
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *BridgeController) reconcile(ctx context.Context) error {
	c.mu.Lock()
	stopping := make([]string, 0, len(c.stopping))
	for meeting := range c.stopping {
		stopping = append(stopping, meeting)
	}
	c.mu.Unlock()
	query, cancel := context.WithTimeout(ctx, 3*time.Second)
	meetings, err := c.store.pending(query, stopping)
	cancel()
	if err != nil {
		return err
	}
	var first error
	for _, meeting := range meetings {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		call, cancel := context.WithTimeout(ctx, 2*time.Second)
		v, live, err := c.store.locked(call, meeting, func(live bool) (route, error) {
			return c.router.reconcileCascade(call, meeting, live)
		})
		if err == nil && v.Meeting != "" {
			err = c.publishRoute(call, v, live)
		}
		cancel()
		if err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (c *BridgeController) publishRoute(ctx context.Context, v route, live bool) error {
	var first error
	for _, e := range v.Edges {
		if !live && e.State == "stopped" && e.Instance != "" {
			continue
		}
		if live {
			c.router.mu.RLock()
			ready := c.router.available() && c.router.edgeReady(v.Meeting, e, c.router.now())
			c.router.mu.RUnlock()
			if ready {
				continue
			}
		}
		cmd, err := c.command(v, e, live, c.router.now())
		if err == nil {
			var data []byte
			data, err = json.Marshal(cmd)
			if err == nil {
				err = c.publish(ctx, "bridge."+e.Node+".cmd", data)
			}
		}
		if err != nil && first == nil {
			first = err
		}
	}
	return first
}
