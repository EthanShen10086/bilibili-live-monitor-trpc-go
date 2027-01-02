package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

const (
	defaultMQNatsURL         = "nats://127.0.0.1:4222"
	defaultMQStream          = "BILI_LIVE"
	defaultMQSubject         = "bili.live.events"
	defaultMQDLQSubject      = "bili.dlq.live"
	defaultMQDurable         = "live-event-deliverer"
	defaultMQMaxDeliver      = 5
	defaultMQConnectTimeout  = 5 * time.Second
	defaultMQPublishTimeout  = 5 * time.Second
	defaultMQFetchWait       = 300 * time.Millisecond
	defaultMQReconnectDelay  = 500 * time.Millisecond
	defaultMQAckWait         = 30 * time.Second
	defaultMQStreamDupWindow = 2 * time.Minute
	defaultMQStreamMaxAge    = 7 * 24 * time.Hour
)

// MQConfig configures optional NATS JetStream event delivery for live monitor.
type MQConfig struct {
	Enabled    bool   `yaml:"enabled"`
	NatsURL    string `yaml:"nats_url"`
	Stream     string `yaml:"stream"`
	Subject    string `yaml:"subject"`
	DLQSubject string `yaml:"dlq_subject"`
	Durable    string `yaml:"durable"`
	MaxDeliver int    `yaml:"max_deliver"`
	Token      string `yaml:"token,omitempty"`
	TLSCAFile  string `yaml:"tls_ca_file,omitempty"`
}

func isDefaultLiveNATSURL(raw string) bool {
	s := strings.TrimSpace(raw)
	if s == "" {
		return true
	}
	if !strings.Contains(s, "://") {
		s = "nats://" + s
	}
	u, err := url.Parse(s)
	if err != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	if port == "" {
		port = "4222"
	}
	if port != "4222" {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func checkTestLiveNATSGuard(raw string) error {
	if testing.Testing() && isDefaultLiveNATSURL(raw) {
		return fmt.Errorf("refusing to connect to default live NATS URL %q during go test; use an ephemeral embedded test server port", raw)
	}
	return nil
}

func (c MQConfig) effectiveToken() string {
	if t := strings.TrimSpace(c.Token); t != "" {
		return t
	}
	return strings.TrimSpace(os.Getenv("NATS_AUTH_TOKEN"))
}

func (c MQConfig) dialOptions(extra ...nats.Option) ([]nats.Option, error) {
	opts := append([]nats.Option{}, extra...)
	if tok := c.effectiveToken(); tok != "" {
		opts = append(opts, nats.Token(tok))
	}
	if ca := strings.TrimSpace(c.TLSCAFile); ca != "" {
		info, err := os.Stat(ca)
		if err != nil || info.IsDir() {
			return nil, fmt.Errorf("invalid mq.tls_ca_file: %s", ca)
		}
		opts = append(opts, nats.RootCAs(ca))
	}
	return opts, nil
}

func (c MQConfig) normalized() MQConfig {
	if c.NatsURL == "" {
		c.NatsURL = defaultMQNatsURL
	}
	if c.Stream == "" {
		c.Stream = defaultMQStream
	}
	if c.Subject == "" {
		c.Subject = defaultMQSubject
	}
	if c.DLQSubject == "" {
		c.DLQSubject = defaultMQDLQSubject
	}
	if c.Durable == "" {
		c.Durable = defaultMQDurable
	}
	if c.MaxDeliver <= 0 {
		c.MaxDeliver = defaultMQMaxDeliver
	}
	return c
}

func (c MQConfig) validate() error {
	if !c.Enabled {
		return nil
	}
	n := c.normalized()
	if n.NatsURL == "" || n.Stream == "" || n.Subject == "" || n.DLQSubject == "" || n.Durable == "" {
		return fmt.Errorf("invalid mq configuration")
	}
	if n.MaxDeliver < 1 {
		return fmt.Errorf("mq.max_deliver must be >= 1")
	}
	if ca := strings.TrimSpace(n.TLSCAFile); ca != "" {
		info, err := os.Stat(ca)
		if err != nil || info.IsDir() {
			return fmt.Errorf("mq.tls_ca_file must be a readable file")
		}
	}
	return nil
}

type mqLiveEnvelope struct {
	EventKey  string `json:"event_key"`
	JobKey    string `json:"job_key"`
	Kind      string `json:"kind"`
	RoomID    int64  `json:"room_id"`
	Notice    Notice `json:"notice"`
	CreatedAt int64  `json:"created_at"`
}

type mqLiveDLQEnvelope struct {
	mqLiveEnvelope
	Attempts int       `json:"attempts"`
	Error    string    `json:"error"`
	FailedAt time.Time `json:"failed_at"`
}

type liveMQHandler func(ctx context.Context, env mqLiveEnvelope) error

type natsLiveBridge struct {
	cfg        MQConfig
	observer   Observer
	retryDelay time.Duration

	mu        sync.RWMutex
	nc        *nats.Conn
	js        nats.JetStreamContext
	sub       *nats.Subscription
	handlers  map[int64]liveMQHandler
	connected atomic.Bool

	wg     sync.WaitGroup
	cancel context.CancelFunc
}

func newNATSLiveBridge(cfg MQConfig, obs Observer) *natsLiveBridge {
	if obs == nil {
		obs = noopObserver{}
	}
	return &natsLiveBridge{
		cfg:        cfg.normalized(),
		observer:   obs,
		retryDelay: 2 * time.Second,
		handlers:   map[int64]liveMQHandler{},
	}
}

func (b *natsLiveBridge) Connected() bool {
	return b != nil && b.connected.Load()
}

func (b *natsLiveBridge) RegisterHandler(roomID int64, fn liveMQHandler) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.handlers[roomID] = fn
	b.mu.Unlock()
}

func (b *natsLiveBridge) UnregisterHandler(roomID int64) {
	if b == nil {
		return
	}
	b.mu.Lock()
	delete(b.handlers, roomID)
	b.mu.Unlock()
}

func (b *natsLiveBridge) handlerFor(roomID int64) liveMQHandler {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if fn, ok := b.handlers[roomID]; ok {
		return fn
	}
	return b.handlers[0]
}

func (b *natsLiveBridge) Start(parent context.Context) {
	if b == nil {
		return
	}
	ctx, cancel := context.WithCancel(parent)
	b.cancel = cancel
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		defer recoverAndLog("nats_live_bridge")
		b.run(ctx)
	}()
}

func (b *natsLiveBridge) Close() {
	if b == nil {
		return
	}
	if b.cancel != nil {
		b.cancel()
	}
	b.wg.Wait()
	b.mu.Lock()
	nc := b.nc
	b.sub = nil
	b.js = nil
	b.nc = nil
	b.mu.Unlock()
	// Do NOT call sub.Unsubscribe() on a JetStream durable consumer: in nats.go,
	// Unsubscribe deletes the durable consumer and its ack_floor on the server,
	// causing the next startup to recreate the consumer with DeliverAll and replay
	// historical messages. Closing nc after the fetch loop stops preserves the
	// durable consumer and its ack_floor across restarts.
	if nc != nil {
		if err := nc.FlushTimeout(2 * time.Second); err != nil && !errors.Is(err, nats.ErrConnectionClosed) {
			slog.Warn("nats_flush_failed", "error", err.Error())
		}
		nc.Close()
	}
	b.setConnected(false)
}

func (b *natsLiveBridge) setConnected(v bool) {
	b.connected.Store(v)
	setMQConnected(b.observer, v)
}

func (b *natsLiveBridge) Publish(ctx context.Context, env mqLiveEnvelope) error {
	if b == nil {
		return errors.New("nats bridge disabled")
	}
	b.mu.RLock()
	nc, js := b.nc, b.js
	b.mu.RUnlock()
	if nc == nil || js == nil || !nc.IsConnected() {
		recordMQMessage(b.observer, "publish", "error")
		return nats.ErrDisconnected
	}
	payload, err := json.Marshal(env)
	if err != nil {
		recordMQMessage(b.observer, "publish", "error")
		return err
	}
	pubCtx, cancel := context.WithTimeout(ctx, defaultMQPublishTimeout)
	defer cancel()
	opts := []nats.PubOpt{nats.Context(pubCtx)}
	if env.EventKey != "" {
		opts = append(opts, nats.MsgId(env.EventKey))
	}
	if _, err := js.Publish(b.cfg.Subject, payload, opts...); err != nil {
		recordMQMessage(b.observer, "publish", "error")
		return err
	}
	recordMQMessage(b.observer, "publish", "ok")
	return nil
}

func (b *natsLiveBridge) run(ctx context.Context) {
	for ctx.Err() == nil {
		if err := b.ensureReady(ctx); err != nil {
			b.setConnected(false)
			if Pause(ctx, defaultMQReconnectDelay) != nil {
				return
			}
			continue
		}
		b.setConnected(true)
		b.consumeUntilError(ctx)
		if ctx.Err() != nil {
			return
		}
		if Pause(ctx, defaultMQReconnectDelay) != nil {
			return
		}
	}
}

func (b *natsLiveBridge) ensureReady(ctx context.Context) error {
	js, err := b.ensureConnection()
	if err != nil {
		return err
	}
	if err := b.ensureStream(ctx, js); err != nil {
		return err
	}
	return b.ensureSubscription(js)
}

func (b *natsLiveBridge) ensureConnection() (nats.JetStreamContext, error) {
	b.mu.RLock()
	nc, js := b.nc, b.js
	b.mu.RUnlock()
	if nc != nil && js != nil && !nc.IsClosed() {
		if !nc.IsConnected() {
			return nil, nats.ErrDisconnected
		}
		return js, nil
	}
	if err := checkTestLiveNATSGuard(b.cfg.NatsURL); err != nil {
		return nil, err
	}
	opts, err := b.cfg.dialOptions(
		nats.Name("bilibili-live-monitor"),
		nats.Timeout(defaultMQConnectTimeout),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(defaultMQReconnectDelay),
		nats.DisconnectErrHandler(func(_ *nats.Conn, _ error) {
			b.setConnected(false)
		}),
		nats.ReconnectHandler(func(_ *nats.Conn) {
			b.setConnected(true)
		}),
		nats.ClosedHandler(func(_ *nats.Conn) {
			b.setConnected(false)
		}),
	)
	if err != nil {
		return nil, err
	}
	conn, err := nats.Connect(b.cfg.NatsURL, opts...)
	if err != nil {
		return nil, err
	}
	jsCtx, err := conn.JetStream()
	if err != nil {
		conn.Close()
		return nil, err
	}
	b.mu.Lock()
	old := b.nc
	b.nc = conn
	b.js = jsCtx
	b.sub = nil
	b.mu.Unlock()
	if old != nil && !old.IsClosed() {
		old.Close()
	}
	return jsCtx, nil
}

func (b *natsLiveBridge) ensureStream(ctx context.Context, js nats.JetStreamContext) error {
	streamCtx, cancel := context.WithTimeout(ctx, defaultMQPublishTimeout)
	defer cancel()
	if _, err := js.StreamInfo(b.cfg.Stream, nats.Context(streamCtx)); err == nil {
		return nil
	}
	_, err := js.AddStream(&nats.StreamConfig{
		Name:       b.cfg.Stream,
		Subjects:   []string{b.cfg.Subject, b.cfg.DLQSubject},
		Storage:    nats.FileStorage,
		Duplicates: defaultMQStreamDupWindow,
		MaxAge:     defaultMQStreamMaxAge,
	}, nats.Context(streamCtx))
	return err
}

func (b *natsLiveBridge) ensureSubscription(js nats.JetStreamContext) error {
	b.mu.RLock()
	sub := b.sub
	b.mu.RUnlock()
	if sub != nil && sub.IsValid() {
		return nil
	}
	newSub, err := js.PullSubscribe(
		b.cfg.Subject,
		b.cfg.Durable,
		nats.BindStream(b.cfg.Stream),
		nats.ManualAck(),
		nats.AckExplicit(),
		nats.AckWait(defaultMQAckWait),
		nats.MaxDeliver(b.cfg.MaxDeliver),
	)
	if err != nil {
		return err
	}
	b.mu.Lock()
	b.sub = newSub
	b.mu.Unlock()
	return nil
}

func (b *natsLiveBridge) consumeUntilError(ctx context.Context) {
	for ctx.Err() == nil {
		b.mu.RLock()
		sub := b.sub
		nc := b.nc
		b.mu.RUnlock()
		if sub == nil || nc == nil || !nc.IsConnected() {
			b.setConnected(false)
			return
		}
		msgs, err := sub.Fetch(1, nats.MaxWait(defaultMQFetchWait))
		if err != nil {
			if errors.Is(err, nats.ErrTimeout) {
				continue
			}
			b.setConnected(false)
			b.mu.Lock()
			b.sub = nil
			b.mu.Unlock()
			return
		}
		for _, msg := range msgs {
			b.handleMessage(ctx, msg)
		}
	}
}

func (b *natsLiveBridge) handleMessage(ctx context.Context, msg *nats.Msg) {
	var env mqLiveEnvelope
	if err := json.Unmarshal(msg.Data, &env); err != nil {
		recordMQMessage(b.observer, "consume", "error")
		b.publishDLQ(ctx, env, 1, fmt.Errorf("decode envelope: %w", err))
		logMQAckErr("term", msg.Term())
		return
	}
	fn := b.handlerFor(env.RoomID)
	if fn == nil {
		recordMQMessage(b.observer, "consume", "retry")
		logMQAckErr("nak", msg.NakWithDelay(b.retryDelay))
		return
	}
	err := fn(ctx, env)
	if err == nil {
		recordMQMessage(b.observer, "consume", "ok")
		logMQAckErr("ack", msg.Ack())
		return
	}
	attempts := 1
	if md, mdErr := msg.Metadata(); mdErr == nil && md != nil && md.NumDelivered > 0 {
		attempts = int(md.NumDelivered)
	}
	if Retryable(err) && attempts < b.cfg.MaxDeliver {
		recordMQMessage(b.observer, "consume", "retry")
		delay := b.retryDelay * time.Duration(attempts)
		logMQAckErr("nak", msg.NakWithDelay(delay))
		return
	}
	recordMQMessage(b.observer, "consume", "error")
	b.publishDLQ(ctx, env, attempts, err)
	logMQAckErr("term", msg.Term())
}

func (b *natsLiveBridge) publishDLQ(ctx context.Context, env mqLiveEnvelope, attempts int, cause error) {
	b.mu.RLock()
	js := b.js
	b.mu.RUnlock()
	if js == nil {
		recordMQMessage(b.observer, "dlq", "error")
		return
	}
	dlq := mqLiveDLQEnvelope{
		mqLiveEnvelope: env,
		Attempts:       attempts,
		Error:          cause.Error(),
		FailedAt:       time.Now().UTC(),
	}
	payload, err := json.Marshal(dlq)
	if err != nil {
		recordMQMessage(b.observer, "dlq", "error")
		return
	}
	pubCtx, cancel := context.WithTimeout(ctx, defaultMQPublishTimeout)
	defer cancel()
	if _, err := js.Publish(b.cfg.DLQSubject, payload, nats.Context(pubCtx)); err != nil {
		recordMQMessage(b.observer, "dlq", "error")
		return
	}
	recordMQMessage(b.observer, "dlq", "ok")
}

func logMQAckErr(op string, err error) {
	if err != nil && !errors.Is(err, nats.ErrConnectionClosed) {
		slog.Warn("nats_msg_"+op+"_failed", "error", err.Error())
	}
}
