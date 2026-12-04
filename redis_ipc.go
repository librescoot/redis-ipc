package redis_ipc

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

// ErrNil is returned when a key or field does not exist in Redis.
var ErrNil = redis.Nil

// Codec handles message serialization/deserialization
type Codec interface {
	Encode(v any) ([]byte, error)
	Decode(data []byte, v any) error
}

// JSONCodec is the default codec using JSON
type JSONCodec struct{}

func (JSONCodec) Encode(v any) ([]byte, error)    { return json.Marshal(v) }
func (JSONCodec) Decode(data []byte, v any) error { return json.Unmarshal(data, v) }

// StringCodec passes strings through unchanged
type StringCodec struct{}

func (StringCodec) Encode(v any) ([]byte, error) {
	switch val := v.(type) {
	case string:
		return []byte(val), nil
	case []byte:
		return val, nil
	default:
		return nil, fmt.Errorf("StringCodec: expected string or []byte, got %T", v)
	}
}

func (StringCodec) Decode(data []byte, v any) error {
	switch ptr := v.(type) {
	case *string:
		*ptr = string(data)
		return nil
	case *[]byte:
		*ptr = data
		return nil
	default:
		return fmt.Errorf("StringCodec: expected *string or *[]byte, got %T", v)
	}
}

// options holds client configuration
type options struct {
	address             string
	port                int
	retryInterval       time.Duration
	retryIntervalSet    bool
	pubsubCheckInterval time.Duration
	maxRetries          int
	poolSize            int
	dialTimeout         time.Duration
	logger              *slog.Logger
	codec               Codec
	onConnect           func()
	onDisconnect        func(error)
}

func defaultOptions() *options {
	return &options{
		address:             "localhost",
		port:                6379,
		retryInterval:       5 * time.Second,
		pubsubCheckInterval: 3 * time.Second,
		maxRetries:          3,
		poolSize:            3,
		dialTimeout:         2 * time.Second,
		logger:              slog.New(slog.NewTextHandler(os.Stderr, nil)),
		codec:               JSONCodec{},
	}
}

// Option configures the client
type Option func(*options)

// WithAddress sets the Redis server address
func WithAddress(addr string) Option {
	return func(o *options) { o.address = addr }
}

// WithPort sets the Redis server port
func WithPort(port int) Option {
	return func(o *options) { o.port = port }
}

// WithRetryInterval sets the connection monitoring interval
func WithRetryInterval(d time.Duration) Option {
	return func(o *options) { o.retryInterval = d; o.retryIntervalSet = true }
}

// WithMaxRetries sets the maximum number of retries for commands
func WithMaxRetries(n int) Option {
	return func(o *options) { o.maxRetries = n }
}

// WithPoolSize sets the connection pool size
func WithPoolSize(n int) Option {
	return func(o *options) { o.poolSize = n }
}

// WithDialTimeout sets the connection timeout
func WithDialTimeout(d time.Duration) Option {
	return func(o *options) { o.dialTimeout = d }
}

// WithLogger sets a custom logger
func WithLogger(logger *slog.Logger) Option {
	return func(o *options) { o.logger = logger }
}

// WithCodec sets the message codec (default: JSONCodec)
func WithCodec(codec Codec) Option {
	return func(o *options) { o.codec = codec }
}

// WithOnConnect sets a callback invoked when connection is established
func WithOnConnect(fn func()) Option {
	return func(o *options) { o.onConnect = fn }
}

// WithOnDisconnect sets a callback invoked when connection is lost
func WithOnDisconnect(fn func(error)) Option {
	return func(o *options) { o.onDisconnect = fn }
}

// WithURL sets the Redis server address from a URL string.
// Supports formats: "redis://host:port", "host:port", or just "host".
// The redis:// scheme is optional. Port defaults to 6379 if not specified.
func WithURL(rawURL string) Option {
	return func(o *options) {
		// Handle bare host:port or host without scheme
		if !strings.Contains(rawURL, "://") {
			rawURL = "redis://" + rawURL
		}

		u, err := url.Parse(rawURL)
		if err != nil {
			o.logger.Error("WithURL: failed to parse URL", "url", rawURL, "error", err)
			return
		}

		if u.Hostname() != "" {
			o.address = u.Hostname()
		}

		if u.Port() != "" {
			if port, err := strconv.Atoi(u.Port()); err == nil {
				o.port = port
			}
		}
	}
}

// Loopback does not have a separate network link to fail silently. Keep a
// slower health check for an unresponsive local server, while preserving the
// existing interval for callers that use connection callbacks.
func (o *options) configureHealthChecks() {
	ip := net.ParseIP(o.address)
	if !strings.EqualFold(o.address, "localhost") && (ip == nil || !ip.IsLoopback()) {
		return
	}
	if !o.retryIntervalSet && o.onConnect == nil && o.onDisconnect == nil {
		o.retryInterval = 30 * time.Second
	}
	o.pubsubCheckInterval = 30 * time.Second
}

// asyncGroup counts fire-and-forget goroutines. Unlike a sync.WaitGroup it
// may gain members while Close waits on it: a service can still issue an
// async write during shutdown, and a WaitGroup forbids Add racing with Wait.
type asyncGroup struct {
	mu   sync.Mutex
	n    int
	idle chan struct{} // closed when n returns to zero
}

func (g *asyncGroup) add() {
	g.mu.Lock()
	if g.n == 0 {
		g.idle = make(chan struct{})
	}
	g.n++
	g.mu.Unlock()
}

func (g *asyncGroup) done() {
	g.mu.Lock()
	g.n--
	if g.n == 0 {
		close(g.idle)
	}
	g.mu.Unlock()
}

// wait returns a channel that is closed once no goroutine is running.
func (g *asyncGroup) wait() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.n == 0 {
		idle := make(chan struct{})
		close(idle)
		return idle
	}
	return g.idle
}

// Client is the main Redis IPC client
type Client struct {
	opts      *options
	redis     *redis.Client
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	async     asyncGroup // tracks fire-and-forget goroutines
	connected bool
	connMu    sync.RWMutex
	hashPubs  sync.Map // cached HashPublisher instances

	// cacheEpoch advances when the server instance changes; HashPublishers
	// drop their change-detection caches when they see a new epoch.
	cacheEpoch atomic.Uint64
	serverMu   sync.Mutex
	runID      string

	// Shared connections. Every channel subscription in the process
	// rides one pub/sub connection, every queue consumer one BRPOP
	// loop. See mux.go.
	pubsubMux *pubsubMux
	queueMux  *queueMux
}

// New creates a new Redis IPC client with functional options
func New(opts ...Option) (*Client, error) {
	o := defaultOptions()
	for _, opt := range opts {
		opt(o)
	}
	o.configureHealthChecks()

	ctx, cancel := context.WithCancel(context.Background())

	redisOpts := &redis.Options{
		Addr:        fmt.Sprintf("%s:%d", o.address, o.port),
		DialTimeout: o.dialTimeout,
		PoolSize:    o.poolSize,
		MaxRetries:  o.maxRetries,
	}

	var c *Client
	redisOpts.OnConnect = func(ctx context.Context, cn *redis.Conn) error {
		c.noteServer(ctx, cn)
		return nil
	}

	rc := redis.NewClient(redisOpts)

	c = &Client{
		opts:   o,
		redis:  rc,
		ctx:    ctx,
		cancel: cancel,
	}
	c.pubsubMux = newPubsubMux(c)
	c.queueMux = newQueueMux(c)

	if err := rc.Ping(ctx).Err(); err != nil {
		cancel()
		return nil, fmt.Errorf("redis connect failed: %w", err)
	}

	// setConnected fires onConnect on the false -> true edge.
	c.setConnected(true)

	c.wg.Add(1)
	go c.monitorConnection()

	return c, nil
}

// noteServer runs on every new connection, including reconnects after a
// Redis restart. A different run_id means a new server instance that has
// lost the values the publishers' caches describe.
func (c *Client) noteServer(ctx context.Context, cn *redis.Conn) {
	info, err := cn.Info(ctx, "server").Result()
	runID := ""
	if err == nil {
		runID = infoField(info, "run_id")
	}

	c.serverMu.Lock()
	defer c.serverMu.Unlock()
	if runID == "" || (c.runID != "" && runID != c.runID) {
		c.cacheEpoch.Add(1)
	}
	if runID != "" {
		c.runID = runID
	}
}

func infoField(info, key string) string {
	for _, line := range strings.Split(info, "\n") {
		if value, ok := strings.CutPrefix(line, key+":"); ok {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func (c *Client) setConnected(connected bool) {
	c.connMu.Lock()
	wasConnected := c.connected
	c.connected = connected
	c.connMu.Unlock()

	if wasConnected && !connected && c.opts.onDisconnect != nil {
		c.opts.onDisconnect(nil)
	} else if !wasConnected && connected && c.opts.onConnect != nil {
		c.opts.onConnect()
	}
}

// Connected returns the current connection status
func (c *Client) Connected() bool {
	c.connMu.RLock()
	defer c.connMu.RUnlock()
	return c.connected
}

// Logger returns the client's logger
func (c *Client) Logger() *slog.Logger {
	return c.opts.logger
}

// Context returns the client's context for operations.
func (c *Client) Context() context.Context {
	return c.ctx
}

// ContextClient wraps a Client with a specific context for operations.
type ContextClient struct {
	*Client
	ctx context.Context
}

// WithContext returns a context-scoped client wrapper.
// Use this when you need a custom context (e.g., with timeout) for operations.
func (c *Client) WithContext(ctx context.Context) *ContextClient {
	return &ContextClient{Client: c, ctx: ctx}
}

// Context returns the custom context for this wrapper.
func (cc *ContextClient) Context() context.Context {
	return cc.ctx
}

// Codec returns the client's codec
func (c *Client) Codec() Codec {
	return c.opts.codec
}

func (c *Client) monitorConnection() {
	defer c.wg.Done()

	ticker := time.NewTicker(c.opts.retryInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			err := c.redis.Ping(c.ctx).Err()
			if err != nil {
				c.opts.logger.Error("connection check failed", "error", err)
				c.setConnected(false)
			} else {
				c.setConnected(true)
			}
		}
	}
}

// Close gracefully shuts down the client, waiting for handlers to finish
func (c *Client) Close() error {
	return c.CloseWithTimeout(30 * time.Second)
}

// CloseWithTimeout shuts down the client with a maximum wait time
func (c *Client) CloseWithTimeout(timeout time.Duration) error {
	c.cancel()

	// Wait for fire-and-forget goroutines to complete before closing Redis,
	// so async Set/Publish operations can finish their pipeline execution.
	select {
	case <-c.async.wait():
	case <-time.After(timeout):
		c.opts.logger.Warn("async operations timeout during shutdown", "timeout", timeout)
	}

	// Close the shared pub/sub connection first: that closes the message
	// channel its dispatch loop reads from, which is what stops the
	// subscriber goroutines. Context cancellation alone does not.
	if err := c.pubsubMux.close(); err != nil && err != redis.ErrClosed {
		c.opts.logger.Debug("pubsub mux close", "error", err)
	}
	c.queueMux.close()

	err := c.redis.Close()

	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// All goroutines finished
	case <-time.After(timeout):
		c.opts.logger.Warn("shutdown timeout, some handlers may not have finished", "timeout", timeout)
	}

	return err
}

// Subscribe creates or retrieves a typed subscription
func Subscribe[T any](c *Client, channel string, handler func(T) error) (*Subscription[T], error) {
	sub := &Subscription[T]{
		client:  c,
		channel: channel,
		handler: handler,
	}
	return sub, sub.start()
}

// Subscription is a typed channel subscription
type Subscription[T any] struct {
	client  *Client
	channel string
	handler func(T) error
	sub     *pubsubSub
}

func (s *Subscription[T]) start() error {
	sub, err := s.client.pubsubMux.subscribe(s.channel, false, func(payload string) {
		var val T
		if err := s.client.opts.codec.Decode([]byte(payload), &val); err != nil {
			s.client.opts.logger.Error("decode error", "channel", s.channel, "error", err)
			return
		}
		if err := s.handler(val); err != nil {
			s.client.opts.logger.Error("handler error", "channel", s.channel, "error", err)
		}
	})
	if err != nil {
		return err
	}
	s.sub = sub
	return nil
}

// Unsubscribe stops the subscription
func (s *Subscription[T]) Unsubscribe() error {
	if s.sub == nil {
		return nil
	}
	return s.client.pubsubMux.unsubscribe(s.sub)
}

// HandleRequests creates a typed queue handler. The queue joins the
// client's shared BRPOP loop: every queue in the process is served by
// one blocking connection, with a dedicated goroutine per queue so a
// slow handler only stalls its own queue.
func HandleRequests[T any](c *Client, queue string, handler func(T) error) *QueueHandler[T] {
	qh := &QueueHandler[T]{
		client:  c,
		queue:   queue,
		handler: handler,
	}
	sub, err := c.queueMux.register(queue, qh.dispatch)
	if err != nil {
		c.opts.logger.Error("queue handler registration failed", "queue", queue, "error", err)
		return qh
	}
	qh.sub = sub
	return qh
}

// QueueHandler processes messages from a Redis list
type QueueHandler[T any] struct {
	client  *Client
	queue   string
	handler func(T) error
	sub     *queueSub
	stopped bool
	stopMu  sync.Mutex
}

// Stop stops the queue handler
func (qh *QueueHandler[T]) Stop() {
	qh.stopMu.Lock()
	already := qh.stopped
	qh.stopped = true
	qh.stopMu.Unlock()

	if !already && qh.sub != nil {
		qh.client.queueMux.unregister(qh.sub)
	}
}

func (qh *QueueHandler[T]) isStopped() bool {
	qh.stopMu.Lock()
	defer qh.stopMu.Unlock()
	return qh.stopped
}

func (qh *QueueHandler[T]) dispatch(payload string) {
	if qh.isStopped() {
		return
	}

	var val T
	if err := qh.client.opts.codec.Decode([]byte(payload), &val); err != nil {
		qh.client.opts.logger.Error("decode error", "queue", qh.queue, "error", err)
		return
	}

	if err := qh.handler(val); err != nil {
		qh.client.opts.logger.Error("handler error", "queue", qh.queue, "error", err)
	}
}

// brpopBlockingTimeout is the server-side BRPOP timeout. A long timeout
// collapses the poll loop into a near-idle blocking wait — we don't need
// sub-second reactivity for queue commands, and 1-second polling on a
// localhost Redis made transient client ReadTimeouts disproportionately
// visible in logs. Shutdown still unblocks immediately because ctx
// cancellation closes the connection.
const brpopBlockingTimeout = 30 * time.Second

// Router provides message-type based routing for a channel
type Router struct {
	client   *Client
	channel  string
	handlers map[string]func(json.RawMessage) error
	mu       sync.RWMutex
	sub      *pubsubSub
}

// Envelope is the standard message format for routed messages
type Envelope struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

// NewRouter creates a message router for a channel
func (c *Client) NewRouter(channel string) *Router {
	return &Router{
		client:   c,
		channel:  channel,
		handlers: make(map[string]func(json.RawMessage) error),
	}
}

// Handle registers a typed handler for a message type
func Handle[T any](r *Router, msgType string, handler func(T) error) *Router {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.handlers[msgType] = func(data json.RawMessage) error {
		var val T
		if err := json.Unmarshal(data, &val); err != nil {
			return fmt.Errorf("decode %s: %w", msgType, err)
		}
		return handler(val)
	}
	return r
}

// Start begins listening for messages
func (r *Router) Start() error {
	sub, err := r.client.pubsubMux.subscribe(r.channel, false, r.dispatch)
	if err != nil {
		return err
	}
	r.sub = sub
	return nil
}

func (r *Router) dispatch(payload string) {
	var env Envelope
	if err := json.Unmarshal([]byte(payload), &env); err != nil {
		r.client.opts.logger.Error("envelope decode error", "channel", r.channel, "error", err)
		return
	}

	r.mu.RLock()
	handler, ok := r.handlers[env.Type]
	r.mu.RUnlock()

	if !ok {
		r.client.opts.logger.Warn("no handler for message type", "channel", r.channel, "type", env.Type)
		return
	}

	if err := handler(env.Data); err != nil {
		r.client.opts.logger.Error("handler error", "channel", r.channel, "type", env.Type, "error", err)
	}
}

// Stop stops the router
func (r *Router) Stop() error {
	if r.sub == nil {
		return nil
	}
	return r.client.pubsubMux.unsubscribe(r.sub)
}

// PublishRouted publishes a message with type routing
func PublishRouted[T any](c *Client, channel, msgType string, data T) error {
	dataBytes, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("marshal data: %w", err)
	}

	env := Envelope{
		Type: msgType,
		Data: dataBytes,
	}

	envBytes, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("marshal envelope: %w", err)
	}

	return c.redis.Publish(c.Context(), channel, envBytes).Err()
}

// TxGroup batches Redis commands for atomic execution
type TxGroup struct {
	client *Client
	pipe   redis.Pipeliner
}

// NewTxGroup creates a new transaction group
func (c *Client) NewTxGroup() *TxGroup {
	return &TxGroup{
		client: c,
		pipe:   c.redis.Pipeline(),
	}
}

// Add queues a Redis command
func (g *TxGroup) Add(cmd string, args ...interface{}) *TxGroup {
	cmdArgs := append([]interface{}{cmd}, args...)
	g.pipe.Do(g.client.ctx, cmdArgs...)
	return g
}

// Exec executes all queued commands and returns results
func (g *TxGroup) Exec() ([]interface{}, error) {
	cmders, err := g.pipe.Exec(g.client.Context())
	if err != nil && err != redis.Nil {
		return nil, err
	}

	results := make([]interface{}, len(cmders))
	for i, cmder := range cmders {
		val, err := cmder.(*redis.Cmd).Result()
		if err != nil && err != redis.Nil {
			results[i] = err
			continue
		}
		results[i] = val
	}

	g.pipe = g.client.redis.Pipeline()
	return results, nil
}

// Direct Redis operations with context

// Do executes a Redis command
func (c *Client) Do(cmd string, args ...interface{}) (interface{}, error) {
	cmdArgs := append([]interface{}{cmd}, args...)
	return c.redis.Do(c.Context(), cmdArgs...).Result()
}

// Get retrieves the value of a key
func (c *Client) Get(key string) (string, error) {
	return c.redis.Get(c.Context(), key).Result()
}

// Set sets the value of a key
func (c *Client) Set(key string, value interface{}, expiration time.Duration) error {
	return c.redis.Set(c.Context(), key, value, expiration).Err()
}

// HGet retrieves the value of a hash field
func (c *Client) HGet(key, field string) (string, error) {
	return c.redis.HGet(c.Context(), key, field).Result()
}

// HSet sets the value of a hash field
func (c *Client) HSet(key, field string, value interface{}) error {
	return c.redis.HSet(c.Context(), key, field, value).Err()
}

// HGetAll retrieves all fields and values of a hash
func (c *Client) HGetAll(key string) (map[string]string, error) {
	return c.redis.HGetAll(c.Context(), key).Result()
}

// LPush inserts values at the head of a list
func (c *Client) LPush(key string, values ...interface{}) (int64, error) {
	return c.redis.LPush(c.Context(), key, values...).Result()
}

// RPush inserts values at the tail of a list
func (c *Client) RPush(key string, values ...interface{}) (int64, error) {
	return c.redis.RPush(c.Context(), key, values...).Result()
}

// LPop removes and returns the first element of a list
func (c *Client) LPop(key string) (string, error) {
	return c.redis.LPop(c.Context(), key).Result()
}

// RPop removes and returns the last element of a list
func (c *Client) RPop(key string) (string, error) {
	return c.redis.RPop(c.Context(), key).Result()
}

// BLPop blocks until it can remove and return the first element of a list
func (c *Client) BLPop(timeout time.Duration, keys ...string) ([]string, error) {
	return c.redis.BLPop(c.Context(), timeout, keys...).Result()
}

// BRPop blocks until it can remove and return the last element of a list
func (c *Client) BRPop(timeout time.Duration, keys ...string) ([]string, error) {
	return c.redis.BRPop(c.Context(), timeout, keys...).Result()
}

// Publish publishes a message to a channel.
// By default, this is async (fire-and-forget) for performance.
// Use Sync() option when you need to confirm the publish succeeded
// or need the subscriber count.
func (c *Client) Publish(channel string, message interface{}, opts ...SetOption) (int64, error) {
	cfg := defaultSetConfig()
	for _, opt := range opts {
		opt(cfg)
	}

	if cfg.sync {
		return c.redis.Publish(c.Context(), channel, message).Result()
	}

	// Async: fire and forget
	c.async.add()
	go func() {
		defer c.async.done()
		if err := c.redis.Publish(context.Background(), channel, message).Err(); err != nil {
			c.opts.logger.Error("async Publish failed", "channel", channel, "error", err)
		}
	}()
	return 0, nil
}

// PublishTyped publishes a typed message using the client's codec.
// By default async; use Sync() for synchronous operation.
func PublishTyped[T any](c *Client, channel string, message T, opts ...SetOption) error {
	data, err := c.opts.codec.Encode(message)
	if err != nil {
		return fmt.Errorf("encode message: %w", err)
	}

	cfg := defaultSetConfig()
	for _, opt := range opts {
		opt(cfg)
	}

	if cfg.sync {
		return c.redis.Publish(c.Context(), channel, data).Err()
	}

	c.async.add()
	go func() {
		defer c.async.done()
		if err := c.redis.Publish(context.Background(), channel, data).Err(); err != nil {
			c.opts.logger.Error("async PublishTyped failed", "channel", channel, "error", err)
		}
	}()
	return nil
}

// SendRequest sends a typed message to a queue
func SendRequest[T any](c *Client, queue string, message T) error {
	data, err := c.opts.codec.Encode(message)
	if err != nil {
		return fmt.Errorf("encode message: %w", err)
	}
	return c.redis.LPush(c.Context(), queue, data).Err()
}

// Incr increments the integer value of a key by one
func (c *Client) Incr(key string) (int64, error) {
	return c.redis.Incr(c.Context(), key).Result()
}

// Decr decrements the integer value of a key by one
func (c *Client) Decr(key string) (int64, error) {
	return c.redis.Decr(c.Context(), key).Result()
}

// Exists checks if keys exist
func (c *Client) Exists(keys ...string) (int64, error) {
	return c.redis.Exists(c.Context(), keys...).Result()
}

// Del deletes keys
func (c *Client) Del(keys ...string) (int64, error) {
	return c.redis.Del(c.Context(), keys...).Result()
}

// Expire sets a key's time to live
func (c *Client) Expire(key string, expiration time.Duration) (bool, error) {
	return c.redis.Expire(c.Context(), key, expiration).Result()
}

// Raw returns the underlying go-redis client for advanced operations
func (c *Client) Raw() *redis.Client {
	return c.redis
}

// Ping checks if the Redis server is reachable
func (c *Client) Ping() error {
	return c.redis.Ping(c.Context()).Err()
}

// Hash returns a cached HashPublisher for the given hash name.
// Publishers are created on first access and reused thereafter.
// This is more ergonomic than NewHashPublisher when you don't need
// to store the publisher in a struct field.
func (c *Client) Hash(name string) *HashPublisher {
	if pub, ok := c.hashPubs.Load(name); ok {
		return pub.(*HashPublisher)
	}
	pub := c.NewHashPublisher(name)
	c.hashPubs.Store(name, pub)
	return pub
}
