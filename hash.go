package redis_ipc

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// SetOption configures Set/SetMany behavior
type SetOption func(*setConfig)

type setConfig struct {
	publish bool
	sync    bool
}

func defaultSetConfig() *setConfig {
	return &setConfig{publish: true, sync: false}
}

// NoPublish prevents publishing after the set operation.
// Use when you want to update state without notifying subscribers.
func NoPublish() SetOption {
	return func(c *setConfig) { c.publish = false }
}

// Sync makes the operation synchronous, blocking until Redis confirms.
// By default, Set/SetMany are async (fire-and-forget) for performance.
// Use Sync() when you need to confirm the write succeeded.
func Sync() SetOption {
	return func(c *setConfig) { c.sync = true }
}

// hashWriteTimeout bounds one queued HashPublisher write, so a write stuck on
// an unreachable server holds up the writes behind it for a bounded time.
const hashWriteTimeout = 5 * time.Second

// HashPublisher provides atomic HSET + PUBLISH with change detection.
// This matches the Librescoot pattern where:
// - State is stored in a Redis hash
// - Changes are notified via pub/sub with the field name as payload
// - Consumers fetch the value using HGET
//
// Writes from one publisher reach Redis in call order, whether async or
// Sync(): every write goes through a single per-publisher queue.
type HashPublisher struct {
	client  *Client
	hash    string
	channel string

	mu sync.Mutex
	// previous mirrors the values this publisher has queued, for change
	// detection. It is updated when a write is queued, in queue order; a
	// failed write drops the fields it touched rather than restoring older
	// values, which a later queued write may already have replaced.
	previous map[string]string
	epoch    uint64
	writes   []*hashWrite
	writing  bool
}

// lock takes hp.mu, first dropping the cache if the client has connected to
// a new Redis instance since the cache was last used.
func (hp *HashPublisher) lock() {
	hp.mu.Lock()
	if epoch := hp.client.cacheEpoch.Load(); epoch != hp.epoch {
		hp.previous = make(map[string]string)
		hp.epoch = epoch
	}
}

// hashWrite is one queued pipeline. A nil queue func is a barrier.
type hashWrite struct {
	name  string
	tx    bool
	queue func(ctx context.Context, pipe redis.Pipeliner)
	// fields are dropped from the cache if the write fails; all drops the
	// whole cache.
	fields []string
	all    bool
	done   chan error // nil for async writes
}

// NewHashPublisher creates a publisher for a hash.
// By convention, the channel name equals the hash name.
func (c *Client) NewHashPublisher(hash string) *HashPublisher {
	return c.NewHashPublisherWithChannel(hash, hash)
}

// NewHashPublisherWithChannel creates a publisher with a custom channel name.
func (c *Client) NewHashPublisherWithChannel(hash, channel string) *HashPublisher {
	return &HashPublisher{
		client:   c,
		hash:     hash,
		channel:  channel,
		previous: make(map[string]string),
		epoch:    c.cacheEpoch.Load(),
	}
}

// enqueueLocked queues w behind all earlier writes and starts the writer if
// it is idle. hp.mu must be held, so that the caller's cache update and the
// queue position are taken together. With wait set, the returned channel
// yields the write's result.
func (hp *HashPublisher) enqueueLocked(w *hashWrite, wait bool) <-chan error {
	if wait {
		w.done = make(chan error, 1)
	}
	hp.writes = append(hp.writes, w)
	if !hp.writing {
		hp.writing = true
		hp.client.asyncWg.Add(1)
		go hp.drain()
	}
	return w.done
}

func waitWrite(done <-chan error) error {
	if done == nil {
		return nil
	}
	return <-done
}

// drain runs queued writes one at a time and exits when the queue is empty.
func (hp *HashPublisher) drain() {
	defer hp.client.asyncWg.Done()
	for {
		hp.lock()
		if len(hp.writes) == 0 {
			hp.writes = nil
			hp.writing = false
			hp.mu.Unlock()
			return
		}
		w := hp.writes[0]
		hp.writes[0] = nil
		hp.writes = hp.writes[1:]
		hp.mu.Unlock()

		err := hp.exec(w)
		if err != nil && w.done == nil && hp.client.ctx.Err() != nil {
			// The client is closing and Redis is failing: give up on the
			// backlog instead of timing out each write in turn.
			hp.abandon(err)
		}
	}
}

func (hp *HashPublisher) exec(w *hashWrite) error {
	if w.queue == nil {
		hp.finish(w, nil)
		return nil
	}
	// Async writes outlive the client context so they can complete during
	// Close.
	base := context.Background()
	if w.done != nil {
		base = hp.client.Context()
	}
	ctx, cancel := context.WithTimeout(base, hashWriteTimeout)
	defer cancel()
	var pipe redis.Pipeliner
	if w.tx {
		pipe = hp.client.redis.TxPipeline()
	} else {
		pipe = hp.client.redis.Pipeline()
	}
	w.queue(ctx, pipe)
	_, err := pipe.Exec(ctx)
	if err != nil && w.done == nil {
		hp.client.opts.logger.Error("async "+w.name+" failed", "hash", hp.hash, "error", err)
	}
	hp.finish(w, err)
	return err
}

// finish drops the cache entries of a failed write and reports its result.
func (hp *HashPublisher) finish(w *hashWrite, err error) {
	if err != nil {
		hp.lock()
		if w.all {
			hp.previous = make(map[string]string)
		}
		for _, field := range w.fields {
			delete(hp.previous, field)
		}
		hp.mu.Unlock()
	}
	if w.done != nil {
		w.done <- err
	}
}

// abandon fails every queued write with err.
func (hp *HashPublisher) abandon(err error) {
	hp.lock()
	pending := hp.writes
	hp.writes = nil
	hp.mu.Unlock()
	if len(pending) > 0 {
		hp.client.opts.logger.Error("dropping queued writes on close", "hash", hp.hash, "count", len(pending), "error", err)
	}
	for _, w := range pending {
		hp.finish(w, err)
	}
}

// flush waits until every write queued before it has run.
func (hp *HashPublisher) flush() {
	hp.lock()
	done := hp.enqueueLocked(&hashWrite{}, true)
	hp.mu.Unlock()
	<-done
}

func newSetConfig(opts []SetOption) *setConfig {
	cfg := defaultSetConfig()
	for _, opt := range opts {
		opt(cfg)
	}
	return cfg
}

func fieldNames[V any](fields map[string]V) []string {
	names := make([]string, 0, len(fields))
	for field := range fields {
		names = append(names, field)
	}
	return names
}

// Set atomically sets a hash field and publishes the field name.
// By default, this is async (fire-and-forget) for performance.
// Use Sync() option to wait for Redis confirmation.
// Use NoPublish() to skip publishing.
func (hp *HashPublisher) Set(field string, value any, opts ...SetOption) error {
	cfg := newSetConfig(opts)
	strVal := stringify(value)

	hp.lock()
	hp.previous[field] = strVal
	done := hp.enqueueLocked(&hashWrite{
		name:   "Set",
		fields: []string{field},
		queue: func(ctx context.Context, pipe redis.Pipeliner) {
			pipe.HSet(ctx, hp.hash, field, strVal)
			if cfg.publish {
				pipe.Publish(ctx, hp.channel, field)
			}
		},
	}, cfg.sync)
	hp.mu.Unlock()
	return waitWrite(done)
}

// SetIfChanged atomically sets a hash field and publishes only if the value changed.
// Returns true if the value was changed and published. It waits for Redis.
func (hp *HashPublisher) SetIfChanged(field string, value any) (bool, error) {
	strVal := stringify(value)

	hp.lock()
	if prev, ok := hp.previous[field]; ok && prev == strVal {
		hp.mu.Unlock()
		return false, nil
	}
	hp.previous[field] = strVal
	done := hp.enqueueLocked(&hashWrite{
		name:   "SetIfChanged",
		fields: []string{field},
		queue: func(ctx context.Context, pipe redis.Pipeliner) {
			pipe.HSet(ctx, hp.hash, field, strVal)
			pipe.Publish(ctx, hp.channel, field)
		},
	}, true)
	hp.mu.Unlock()

	if err := <-done; err != nil {
		return false, err
	}
	return true, nil
}

// SetMany atomically sets multiple fields and publishes each one.
// By default, this is async (fire-and-forget) for performance.
// Use Sync() option to wait for Redis confirmation.
// Use NoPublish() to skip publishing.
func (hp *HashPublisher) SetMany(fields map[string]any, opts ...SetOption) error {
	if len(fields) == 0 {
		return nil
	}
	cfg := newSetConfig(opts)
	stringified := stringifyFields(fields)

	hp.lock()
	for field, value := range stringified {
		hp.previous[field] = value
	}
	done := hp.enqueueLocked(&hashWrite{
		name:   "SetMany",
		fields: fieldNames(stringified),
		queue: func(ctx context.Context, pipe redis.Pipeliner) {
			queueHSet(ctx, pipe, hp.hash, stringified)
			if cfg.publish {
				for field := range stringified {
					pipe.Publish(ctx, hp.channel, field)
				}
			}
		},
	}, cfg.sync)
	hp.mu.Unlock()
	return waitWrite(done)
}

// SetManyPublishOne sets multiple fields but publishes only a single notification.
// Useful for batch updates where you only want one notification at the end.
// The notification parameter is published as the message payload.
// By default, this is async (fire-and-forget). Use Sync() for confirmation.
// Use NoPublish() to skip the notification.
func (hp *HashPublisher) SetManyPublishOne(fields map[string]any, notification string, opts ...SetOption) error {
	if len(fields) == 0 {
		return nil
	}
	cfg := newSetConfig(opts)
	stringified := stringifyFields(fields)

	hp.lock()
	for field, value := range stringified {
		hp.previous[field] = value
	}
	done := hp.enqueueLocked(&hashWrite{
		name:   "SetManyPublishOne",
		fields: fieldNames(stringified),
		queue: func(ctx context.Context, pipe redis.Pipeliner) {
			queueHSet(ctx, pipe, hp.hash, stringified)
			if cfg.publish {
				pipe.Publish(ctx, hp.channel, notification)
			}
		},
	}, cfg.sync)
	hp.mu.Unlock()
	return waitWrite(done)
}

func stringifyFields(fields map[string]any) map[string]string {
	out := make(map[string]string, len(fields))
	for field, value := range fields {
		out[field] = stringify(value)
	}
	return out
}

// queueHSet queues one HSET carrying every field. A batch costs a single Redis
// command instead of one per field, which matters on the scooter's MDB where
// the server's CPU time goes mostly into command handling.
func queueHSet[V any](ctx context.Context, pipe redis.Pipeliner, hash string, fields map[string]V) {
	if len(fields) == 0 {
		return
	}
	args := make([]any, 0, 2*len(fields))
	for field, value := range fields {
		args = append(args, field, stringify(value))
	}
	pipe.HSet(ctx, hash, args...)
}

// SetManyIfChanged atomically sets multiple fields, publishing only changed ones.
// Returns the list of fields that were actually changed. It waits for Redis.
func (hp *HashPublisher) SetManyIfChanged(fields map[string]any) ([]string, error) {
	if len(fields) == 0 {
		return nil, nil
	}
	stringified := stringifyFields(fields)

	hp.lock()
	var changed []string
	for field, value := range stringified {
		if prev, ok := hp.previous[field]; !ok || prev != value {
			changed = append(changed, field)
		}
	}
	if len(changed) == 0 {
		hp.mu.Unlock()
		return nil, nil
	}
	for field, value := range stringified {
		hp.previous[field] = value
	}
	done := hp.enqueueLocked(&hashWrite{
		name:   "SetManyIfChanged",
		fields: fieldNames(stringified),
		queue: func(ctx context.Context, pipe redis.Pipeliner) {
			// Set all fields (even unchanged, for consistency)
			queueHSet(ctx, pipe, hp.hash, stringified)
			for _, field := range changed {
				pipe.Publish(ctx, hp.channel, field)
			}
		},
	}, true)
	hp.mu.Unlock()

	return changed, <-done
}

// SetWithTimestamp atomically sets a field, its timestamp, and publishes.
// By default, this is async (fire-and-forget). Use Sync() for confirmation.
// Use NoPublish() to skip publishing.
func (hp *HashPublisher) SetWithTimestamp(field string, value any, opts ...SetOption) error {
	cfg := newSetConfig(opts)
	strVal := stringify(value)
	tsField := field + ":timestamp"
	ts := time.Now().UTC().Format(time.RFC3339)

	hp.lock()
	hp.previous[field] = strVal
	hp.previous[tsField] = ts
	done := hp.enqueueLocked(&hashWrite{
		name:   "SetWithTimestamp",
		fields: []string{field, tsField},
		queue: func(ctx context.Context, pipe redis.Pipeliner) {
			pipe.HSet(ctx, hp.hash, field, strVal, tsField, ts)
			if cfg.publish {
				pipe.Publish(ctx, hp.channel, field)
			}
		},
	}, cfg.sync)
	hp.mu.Unlock()
	return waitWrite(done)
}

// Get retrieves a field value from the hash.
func (hp *HashPublisher) Get(field string) (string, error) {
	return hp.client.redis.HGet(hp.client.Context(), hp.hash, field).Result()
}

// GetAll retrieves all fields from the hash.
func (hp *HashPublisher) GetAll() (map[string]string, error) {
	return hp.client.redis.HGetAll(hp.client.Context(), hp.hash).Result()
}

// Hash returns the hash name.
func (hp *HashPublisher) Hash() string {
	return hp.hash
}

// Channel returns the channel name.
func (hp *HashPublisher) Channel() string {
	return hp.channel
}

// Delete removes a field from the hash and publishes the field name.
// By default, this is async (fire-and-forget). Use Sync() for confirmation.
// Use NoPublish() to skip publishing — useful when retiring a field that
// no consumer should be woken for.
func (hp *HashPublisher) Delete(field string, opts ...SetOption) error {
	cfg := newSetConfig(opts)

	hp.lock()
	delete(hp.previous, field)
	done := hp.enqueueLocked(&hashWrite{
		name:   "Delete",
		fields: []string{field},
		queue: func(ctx context.Context, pipe redis.Pipeliner) {
			pipe.HDel(ctx, hp.hash, field)
			if cfg.publish {
				pipe.Publish(ctx, hp.channel, field)
			}
		},
	}, cfg.sync)
	hp.mu.Unlock()
	return waitWrite(done)
}

// Clear deletes the entire hash and publishes "cleared" in one MULTI/EXEC
// transaction.
// By default, this is async (fire-and-forget). Use Sync() for confirmation.
// Use NoPublish() to skip publishing.
func (hp *HashPublisher) Clear(opts ...SetOption) error {
	cfg := newSetConfig(opts)

	hp.lock()
	hp.previous = make(map[string]string)
	done := hp.enqueueLocked(&hashWrite{
		name: "Clear",
		tx:   true,
		all:  true,
		queue: func(ctx context.Context, pipe redis.Pipeliner) {
			pipe.Del(ctx, hp.hash)
			if cfg.publish {
				pipe.Publish(ctx, hp.channel, "cleared")
			}
		},
	}, cfg.sync)
	hp.mu.Unlock()
	return waitWrite(done)
}

// ReplaceAll deletes all fields and sets new ones in one MULTI/EXEC
// transaction, so no client observes the hash empty or half-written.
// Publishes "replaced", or "cleared" if fields is nil or empty.
// By default, this is async (fire-and-forget). Use Sync() for confirmation.
// Use NoPublish() to skip publishing.
func (hp *HashPublisher) ReplaceAll(fields map[string]any, opts ...SetOption) error {
	cfg := newSetConfig(opts)
	stringified := stringifyFields(fields)
	notification := "cleared"
	if len(stringified) > 0 {
		notification = "replaced"
	}

	hp.lock()
	hp.previous = make(map[string]string, len(stringified))
	for field, value := range stringified {
		hp.previous[field] = value
	}
	done := hp.enqueueLocked(&hashWrite{
		name: "ReplaceAll",
		tx:   true,
		all:  true,
		queue: func(ctx context.Context, pipe redis.Pipeliner) {
			pipe.Del(ctx, hp.hash)
			queueHSet(ctx, pipe, hp.hash, stringified)
			if cfg.publish {
				pipe.Publish(ctx, hp.channel, notification)
			}
		},
	}, cfg.sync)
	hp.mu.Unlock()
	return waitWrite(done)
}

// HashWatcher subscribes to a channel and fetches hash values on notification.
// This matches the Librescoot consumer pattern.
type HashWatcher struct {
	client        *Client
	hash          string
	channel       string
	handlers      map[string]func(value string) error
	eventHandlers map[string]func() error
	catchAll      func(field, value string) error
	mu            sync.RWMutex
	seenFields    map[string]string

	sub   *pubsubSub
	subMu sync.Mutex

	// Debounce support
	debounce       time.Duration
	debounceTimers map[string]*time.Timer
	debounceValues map[string]string
	debounceMu     sync.Mutex
}

// NewHashWatcher creates a watcher for a hash.
// By convention, the channel name equals the hash name.
func (c *Client) NewHashWatcher(hash string) *HashWatcher {
	return &HashWatcher{
		client:         c,
		hash:           hash,
		channel:        hash,
		seenFields:     make(map[string]string),
		handlers:       make(map[string]func(value string) error),
		eventHandlers:  make(map[string]func() error),
		debounceTimers: make(map[string]*time.Timer),
		debounceValues: make(map[string]string),
	}
}

// NewHashWatcherWithChannel creates a watcher with a custom channel name.
func (c *Client) NewHashWatcherWithChannel(hash, channel string) *HashWatcher {
	return &HashWatcher{
		client:         c,
		hash:           hash,
		channel:        channel,
		seenFields:     make(map[string]string),
		handlers:       make(map[string]func(value string) error),
		eventHandlers:  make(map[string]func() error),
		debounceTimers: make(map[string]*time.Timer),
		debounceValues: make(map[string]string),
	}
}

// SetDebounce sets a debounce duration for handler calls.
// When set, rapid updates to the same field are coalesced - only the last
// value is passed to the handler after the quiet period expires.
func (hw *HashWatcher) SetDebounce(d time.Duration) *HashWatcher {
	hw.debounce = d
	return hw
}

// OnField registers a handler for a specific field.
// When a message is received with this field name, the handler is called
// with the fetched value from the hash.
func (hw *HashWatcher) OnField(field string, handler func(value string) error) *HashWatcher {
	hw.mu.Lock()
	hw.handlers[field] = handler
	hw.mu.Unlock()
	return hw
}

// OnEvent registers a handler for an event-only message.
// Unlike OnField, this does not fetch from the hash - it fires immediately
// when the message is received. Use for notifications that don't have
// corresponding hash state.
func (hw *HashWatcher) OnEvent(event string, handler func() error) *HashWatcher {
	hw.mu.Lock()
	hw.eventHandlers[event] = handler
	hw.mu.Unlock()
	return hw
}

// OnFieldTyped registers a typed handler for a specific field.
// The value is JSON-decoded into the type T.
func OnFieldTyped[T any](hw *HashWatcher, field string, handler func(T) error) *HashWatcher {
	hw.mu.Lock()
	hw.handlers[field] = func(value string) error {
		var val T
		if err := json.Unmarshal([]byte(value), &val); err != nil {
			// Try direct string assignment for string types
			if reflect.TypeOf((*T)(nil)).Elem().Kind() == reflect.String {
				var s any = value
				return handler(s.(T))
			}
			return fmt.Errorf("decode %s: %w", field, err)
		}
		return handler(val)
	}
	hw.mu.Unlock()
	return hw
}

// OnAny registers a catch-all handler for any field not explicitly handled.
func (hw *HashWatcher) OnAny(handler func(field, value string) error) *HashWatcher {
	hw.mu.Lock()
	hw.catchAll = handler
	hw.mu.Unlock()
	return hw
}

// Start begins listening for messages and fetching values.
func (hw *HashWatcher) Start() error {
	sub, err := hw.client.pubsubMux.subscribe(hw.channel, false, hw.processField)
	if err != nil {
		return err
	}
	hw.setSub(sub)
	return nil
}

// StartWithSync subscribes, fetches current state, calls handlers, then processes messages.
// This ensures no messages are missed between initial fetch and subscribe.
// Order: Subscribe (messages buffer) → HGETALL → call handlers → process buffered messages
//
// The subscription rides the client's shared pub/sub connection, but the
// ordering guarantee is unchanged and in fact stricter: subscribe()
// returns only once Redis has confirmed the SUBSCRIBE, and the gated
// subscriber buffers everything that arrives until release() below.
func (hw *HashWatcher) StartWithSync() error {
	sub, err := hw.client.pubsubMux.subscribe(hw.channel, true, hw.processField, hw.resync)
	if err != nil {
		return err
	}
	hw.setSub(sub)

	// Fetch current state and call handlers
	ctx := hw.client.Context()
	values, err := hw.client.redis.HGetAll(ctx, hw.hash).Result()
	if err != nil && err != redis.Nil {
		sub.release()
		return fmt.Errorf("initial fetch failed: %w", err)
	}

	hw.mu.RLock()
	handlers := hw.handlers
	catchAll := hw.catchAll
	hw.mu.RUnlock()

	hw.mu.Lock()
	for field, value := range values {
		hw.seenFields[field] = value
	}
	hw.mu.Unlock()

	for field, value := range values {
		if handler, ok := handlers[field]; ok {
			if err := handler(value); err != nil {
				hw.client.opts.logger.Error("initial sync handler error", "hash", hw.hash, "field", field, "error", err)
			}
		} else if catchAll != nil {
			if err := catchAll(field, value); err != nil {
				hw.client.opts.logger.Error("initial sync catch-all error", "hash", hw.hash, "field", field, "error", err)
			}
		}
	}

	// Ungate message processing now that initial sync is done
	sub.release()

	return nil
}

// resync runs in subscriber order after Redis confirms a re-subscription.
// Notifications arriving during the snapshot remain queued behind it.
func (hw *HashWatcher) resync() error {
	values, err := hw.client.redis.HGetAll(hw.client.Context(), hw.hash).Result()
	if err != nil {
		return err
	}
	hw.mu.Lock()
	previous := hw.seenFields
	hw.seenFields = make(map[string]string, len(values))
	changed := make(map[string]string)
	for field, value := range values {
		hw.seenFields[field] = value
		if old, seen := previous[field]; !seen || old != value {
			changed[field] = value
		}
	}
	for field := range previous {
		if _, ok := values[field]; !ok {
			changed[field] = ""
		}
	}
	hw.mu.Unlock()
	for field, value := range changed {
		if hw.debounce > 0 {
			hw.processFieldDebounced(field, value)
		} else {
			hw.dispatchField(field, value)
		}
	}
	return nil
}

func (hw *HashWatcher) setSub(s *pubsubSub) {
	hw.subMu.Lock()
	hw.sub = s
	hw.subMu.Unlock()
}

// processField fetches and dispatches a field update, with optional debouncing.
func (hw *HashWatcher) processField(field string) {
	// Check for event-only handlers first (no hash fetch needed)
	hw.mu.RLock()
	eventHandler, isEvent := hw.eventHandlers[field]
	hw.mu.RUnlock()

	if isEvent {
		if err := eventHandler(); err != nil {
			hw.client.opts.logger.Error("event handler error", "channel", hw.channel, "event", field, "error", err)
		}
		return
	}

	// Fetch the value from hash
	value, err := hw.client.redis.HGet(hw.client.ctx, hw.hash, field).Result()
	if err != nil {
		if err == redis.Nil {
			// Field was deleted; treat as empty value so handlers see the removal
			value = ""
		} else {
			hw.client.opts.logger.Error("HGET error", "hash", hw.hash, "field", field, "error", err)
			return
		}
	}

	hw.mu.Lock()
	if err == redis.Nil {
		delete(hw.seenFields, field)
	} else {
		hw.seenFields[field] = value
	}
	hw.mu.Unlock()
	if hw.debounce > 0 {
		hw.processFieldDebounced(field, value)
	} else {
		hw.dispatchField(field, value)
	}
}

// processFieldDebounced handles debounced field updates.
func (hw *HashWatcher) processFieldDebounced(field, value string) {
	hw.debounceMu.Lock()
	defer hw.debounceMu.Unlock()

	// Store the latest value
	hw.debounceValues[field] = value

	// Cancel existing timer if any
	if timer, ok := hw.debounceTimers[field]; ok {
		timer.Stop()
	}

	// Create new timer. Use a pointer so the closure can reference it
	// after assignment to check if it's still the current timer.
	var t *time.Timer
	t = time.AfterFunc(hw.debounce, func() {
		hw.debounceMu.Lock()
		// Verify this timer is still the current one for this field.
		// A newer update may have replaced it if Stop() lost the race.
		if hw.debounceTimers[field] != t {
			hw.debounceMu.Unlock()
			return
		}
		v := hw.debounceValues[field]
		delete(hw.debounceTimers, field)
		delete(hw.debounceValues, field)
		hw.debounceMu.Unlock()

		hw.dispatchField(field, v)
	})
	hw.debounceTimers[field] = t
}

// dispatchField calls the appropriate handler for a field.
func (hw *HashWatcher) dispatchField(field, value string) {
	hw.mu.RLock()
	handler, ok := hw.handlers[field]
	catchAll := hw.catchAll
	hw.mu.RUnlock()

	if ok {
		if err := handler(value); err != nil {
			hw.client.opts.logger.Error("handler error", "hash", hw.hash, "field", field, "error", err)
		}
	} else if catchAll != nil {
		if err := catchAll(field, value); err != nil {
			hw.client.opts.logger.Error("catch-all handler error", "hash", hw.hash, "field", field, "error", err)
		}
	}
}

// Stop stops the watcher. The underlying channel stays subscribed on the
// shared connection if another watcher in this process still wants it.
func (hw *HashWatcher) Stop() error {
	hw.subMu.Lock()
	sub := hw.sub
	hw.sub = nil
	hw.subMu.Unlock()

	// Drop pending debounce timers so a stopped watcher cannot fire a
	// handler after Stop returns.
	hw.debounceMu.Lock()
	for field, timer := range hw.debounceTimers {
		timer.Stop()
		delete(hw.debounceTimers, field)
		delete(hw.debounceValues, field)
	}
	hw.debounceMu.Unlock()

	if sub == nil {
		return nil
	}
	return hw.client.pubsubMux.unsubscribe(sub)
}

// FetchAll retrieves all current values from the hash.
// Useful for initial state sync.
func (hw *HashWatcher) FetchAll() (map[string]string, error) {
	return hw.client.redis.HGetAll(hw.client.Context(), hw.hash).Result()
}

// Fetch retrieves a specific field from the hash.
func (hw *HashWatcher) Fetch(field string) (string, error) {
	return hw.client.redis.HGet(hw.client.Context(), hw.hash, field).Result()
}

// FaultSet manages a Redis set of fault codes with pub/sub notification.
//
// Deprecated: prefer FaultReporter, which couples the set, the events:faults
// stream, and the pubsub notification into one primitive so the stream and
// set cannot drift. FaultSet stays for callers that don't need the stream.
type FaultSet struct {
	client  *Client
	setKey  string
	channel string
	payload string
}

// NewFaultSet creates a fault set manager.
// Example: NewFaultSet("battery:0:fault", "battery:0", "fault")
func (c *Client) NewFaultSet(setKey, channel, payload string) *FaultSet {
	return &FaultSet{
		client:  c,
		setKey:  setKey,
		channel: channel,
		payload: payload,
	}
}

// Add adds a fault code to the set and publishes notification.
func (fs *FaultSet) Add(code int) error {
	ctx := fs.client.Context()
	pipe := fs.client.redis.Pipeline()
	pipe.SAdd(ctx, fs.setKey, code)
	pipe.Publish(ctx, fs.channel, fs.payload)
	_, err := pipe.Exec(ctx)
	return err
}

// Remove removes a fault code from the set and publishes notification.
func (fs *FaultSet) Remove(code int) error {
	ctx := fs.client.Context()
	pipe := fs.client.redis.Pipeline()
	pipe.SRem(ctx, fs.setKey, code)
	pipe.Publish(ctx, fs.channel, fs.payload)
	_, err := pipe.Exec(ctx)
	return err
}

// Has checks if a fault code is present.
func (fs *FaultSet) Has(code int) (bool, error) {
	return fs.client.redis.SIsMember(fs.client.Context(), fs.setKey, code).Result()
}

// All returns all fault codes in the set.
func (fs *FaultSet) All() ([]string, error) {
	return fs.client.redis.SMembers(fs.client.Context(), fs.setKey).Result()
}

// Clear removes all fault codes and publishes notification.
func (fs *FaultSet) Clear() error {
	ctx := fs.client.Context()
	pipe := fs.client.redis.Pipeline()
	pipe.Del(ctx, fs.setKey)
	pipe.Publish(ctx, fs.channel, fs.payload)
	_, err := pipe.Exec(ctx)
	return err
}

// SetMany atomically adds/removes multiple codes.
// positive codes are added, negative codes are removed.
func (fs *FaultSet) SetMany(codes []int) error {
	if len(codes) == 0 {
		return nil
	}

	ctx := fs.client.Context()
	pipe := fs.client.redis.Pipeline()
	for _, code := range codes {
		if code > 0 {
			pipe.SAdd(ctx, fs.setKey, code)
		} else if code < 0 {
			pipe.SRem(ctx, fs.setKey, -code)
		}
	}
	pipe.Publish(ctx, fs.channel, fs.payload)
	_, err := pipe.Exec(ctx)
	return err
}

// queueSetManyIfChanged queues HSET + PUBLISH onto an external pipeline without updating the cache.
// Returns a commit function (to call after successful Exec) and the list of changed field names.
func (hp *HashPublisher) queueSetManyIfChanged(ctx context.Context, pipe redis.Pipeliner, fields map[string]any) (func(), []string) {
	if len(fields) == 0 {
		return nil, nil
	}

	stringified := make(map[string]string, len(fields))
	for field, value := range fields {
		stringified[field] = stringify(value)
	}

	hp.lock()
	var changedFields []string
	for field, strVal := range stringified {
		if prev, ok := hp.previous[field]; !ok || prev != strVal {
			changedFields = append(changedFields, field)
		}
	}
	hp.mu.Unlock()

	queueHSet(ctx, pipe, hp.hash, stringified)
	for _, field := range changedFields {
		pipe.Publish(ctx, hp.channel, field)
	}

	commit := func() {
		hp.lock()
		for field, strVal := range stringified {
			hp.previous[field] = strVal
		}
		hp.mu.Unlock()
	}

	return commit, changedFields
}

// queueAdd queues SADD + PUBLISH onto an external pipeline.
func (fs *FaultSet) queueAdd(ctx context.Context, pipe redis.Pipeliner, code int) {
	pipe.SAdd(ctx, fs.setKey, code)
	pipe.Publish(ctx, fs.channel, fs.payload)
}

// queueRemove queues SREM + PUBLISH onto an external pipeline.
func (fs *FaultSet) queueRemove(ctx context.Context, pipe redis.Pipeliner, code int) {
	pipe.SRem(ctx, fs.setKey, code)
	pipe.Publish(ctx, fs.channel, fs.payload)
}

// queueUpdate queues a batch of SADD/SREM + a single PUBLISH onto an external pipeline.
func (fs *FaultSet) queueUpdate(ctx context.Context, pipe redis.Pipeliner, adds, removes []int) {
	for _, code := range adds {
		pipe.SAdd(ctx, fs.setKey, code)
	}
	for _, code := range removes {
		pipe.SRem(ctx, fs.setKey, code)
	}
	if len(adds)+len(removes) > 0 {
		pipe.Publish(ctx, fs.channel, fs.payload)
	}
}

// helper to convert any value to string
func stringify(v any) string {
	switch val := v.(type) {
	case string:
		return val
	case []byte:
		return string(val)
	case fmt.Stringer:
		return val.String()
	default:
		return fmt.Sprintf("%v", v)
	}
}
