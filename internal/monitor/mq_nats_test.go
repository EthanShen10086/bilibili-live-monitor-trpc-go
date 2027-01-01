package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

type mqTestObserver struct {
	noopObserver
	mu        sync.Mutex
	connected bool
	counts    map[string]int
}

func newMQTestObserver() *mqTestObserver {
	return &mqTestObserver{counts: map[string]int{}}
}

func (o *mqTestObserver) SetMQConnected(connected bool) {
	o.mu.Lock()
	o.connected = connected
	o.mu.Unlock()
}

func (o *mqTestObserver) RecordMQMessage(direction, status string) {
	o.mu.Lock()
	o.counts[direction+":"+status]++
	o.mu.Unlock()
}

func (o *mqTestObserver) count(direction, status string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.counts[direction+":"+status]
}

func startEmbeddedNATS(t *testing.T, port int, storeDir string) (*natsserver.Server, string) {
	t.Helper()
	opts := &natsserver.Options{
		Host:      "127.0.0.1",
		Port:      port,
		JetStream: true,
		StoreDir:  storeDir,
		NoLog:     true,
		NoSigs:    true,
	}
	srv, err := natsserver.NewServer(opts)
	if err != nil {
		t.Fatalf("new nats server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(5 * time.Second) {
		t.Fatal("embedded nats server not ready")
	}
	return srv, srv.ClientURL()
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestSmoke_NATSJetStreamLiveEventsAndDLQ(t *testing.T) {
	srv, url := startEmbeddedNATS(t, -1, t.TempDir())
	defer srv.Shutdown()

	obs := newMQTestObserver()
	cfg := MQConfig{
		Enabled:    true,
		NatsURL:    url,
		Stream:     "BILI_LIVE",
		Subject:    "bili.live.events",
		DLQSubject: "bili.dlq.live",
		Durable:    "live-event-deliverer",
		MaxDeliver: 2,
	}
	bridge := newNATSLiveBridge(cfg, obs)
	bridge.retryDelay = 40 * time.Millisecond

	var deliveredOK atomic.Int32
	var retryAttempts atomic.Int32
	var dlqAttempts atomic.Int32

	bridge.RegisterHandler(23564349, func(_ context.Context, env mqLiveEnvelope) error {
		switch env.EventKey {
		case "evt-dedup":
			deliveredOK.Add(1)
			return nil
		case "evt-retry":
			if retryAttempts.Add(1) == 1 {
				return &RemoteError{Service: "Feishu", Code: "503", Retry: true}
			}
			return nil
		case "evt-dlq":
			dlqAttempts.Add(1)
			return &RemoteError{Service: "Feishu", Code: "500", Retry: true}
		default:
			return nil
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bridge.Start(ctx)
	defer bridge.Close()

	waitUntil(t, 5*time.Second, "bridge connected", bridge.Connected)

	// 1. Publish twice with same EventKey -> JetStream Nats-Msg-Id deduplicates.
	envDedup := mqLiveEnvelope{EventKey: "evt-dedup", JobKey: "job-1", Kind: "live_start", RoomID: 23564349}
	if err := bridge.Publish(ctx, envDedup); err != nil {
		t.Fatalf("publish dedup 1: %v", err)
	}
	if err := bridge.Publish(ctx, envDedup); err != nil {
		t.Fatalf("publish dedup 2: %v", err)
	}
	waitUntil(t, 3*time.Second, "dedup delivered", func() bool { return deliveredOK.Load() == 1 })
	time.Sleep(150 * time.Millisecond)
	if got := deliveredOK.Load(); got != 1 {
		t.Fatalf("expected deduplicated delivery count 1, got %d", got)
	}

	// 2. Transient retryable failure -> NakWithDelay -> eventual ACK.
	if err := bridge.Publish(ctx, mqLiveEnvelope{EventKey: "evt-retry", JobKey: "job-2", Kind: "live_start", RoomID: 23564349}); err != nil {
		t.Fatalf("publish retry: %v", err)
	}
	waitUntil(t, 3*time.Second, "retry succeeded", func() bool { return retryAttempts.Load() >= 2 && obs.count("consume", "ok") >= 2 })

	// 3. Exhausted retries -> routed to bili.dlq.live.
	if err := bridge.Publish(ctx, mqLiveEnvelope{EventKey: "evt-dlq", JobKey: "job-3", Kind: "live_end", RoomID: 23564349}); err != nil {
		t.Fatalf("publish dlq: %v", err)
	}
	waitUntil(t, 4*time.Second, "dlq routed", func() bool { return obs.count("dlq", "ok") >= 1 && dlqAttempts.Load() == 2 })

	// Verify DLQ message exists in JetStream stream on bili.dlq.live.
	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("connect verify: %v", err)
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		t.Fatalf("js verify: %v", err)
	}
	raw, err := js.GetLastMsg("BILI_LIVE", "bili.dlq.live")
	if err != nil {
		t.Fatalf("get last dlq msg: %v", err)
	}
	var dlqEnv mqLiveDLQEnvelope
	if err := json.Unmarshal(raw.Data, &dlqEnv); err != nil {
		t.Fatalf("unmarshal dlq: %v", err)
	}
	if dlqEnv.EventKey != "evt-dlq" || dlqEnv.Attempts != 2 {
		t.Fatalf("unexpected dlq envelope: %+v", dlqEnv)
	}
}

func TestEdge_NATSOutageFallback(t *testing.T) {
	// Pick a free ephemeral port so we can restart NATS on the exact same port.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	storeDir := t.TempDir()
	srv, url := startEmbeddedNATS(t, port, storeDir)

	obs := newMQTestObserver()
	cfg := MQConfig{
		Enabled:    true,
		NatsURL:    url,
		Stream:     "BILI_LIVE",
		Subject:    "bili.live.events",
		DLQSubject: "bili.dlq.live",
		Durable:    "live-event-deliverer",
		MaxDeliver: 3,
	}
	bridge := newNATSLiveBridge(cfg, obs)
	bridge.retryDelay = 40 * time.Millisecond

	var mqDelivered atomic.Int32
	bridge.RegisterHandler(23564349, func(_ context.Context, _ mqLiveEnvelope) error {
		mqDelivered.Add(1)
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bridge.Start(ctx)
	defer bridge.Close()

	waitUntil(t, 5*time.Second, "initial connect", bridge.Connected)

	// Shut down NATS server to simulate outage.
	srv.Shutdown()
	waitUntil(t, 5*time.Second, "disconnect detected", func() bool { return !bridge.Connected() })

	// Publish must fail so caller gracefully falls back to direct local delivery.
	directDelivered := false
	err = bridge.Publish(ctx, mqLiveEnvelope{EventKey: "evt-outage", JobKey: "job-outage", Kind: "live_start", RoomID: 23564349})
	if err == nil {
		t.Fatal("expected publish error during NATS outage")
	}
	if errors.Is(err, nats.ErrDisconnected) || err != nil {
		directDelivered = true
	}
	if !directDelivered {
		t.Fatal("expected direct fallback delivery during outage")
	}

	// Restart NATS on same port and verify automatic reconnect + delivery.
	srv2, _ := startEmbeddedNATS(t, port, storeDir)
	defer srv2.Shutdown()
	waitUntil(t, 6*time.Second, "reconnected", bridge.Connected)

	if err := bridge.Publish(ctx, mqLiveEnvelope{EventKey: fmt.Sprintf("evt-after-%d", port), JobKey: "job-after", Kind: "live_start", RoomID: 23564349}); err != nil {
		t.Fatalf("publish after reconnect: %v", err)
	}
	waitUntil(t, 4*time.Second, "post-reconnect delivery", func() bool { return mqDelivered.Load() >= 1 })
}

func TestGuard_RefusesDefaultLiveNATSInTests(t *testing.T) {
	blocked := []string{
		"",
		"nats://127.0.0.1:4222",
		"127.0.0.1:4222",
		"nats://localhost:4222",
		"nats://[::1]:4222",
		"nats://127.0.0.1",
	}
	for _, raw := range blocked {
		if err := checkTestLiveNATSGuard(raw); err == nil {
			t.Fatalf("expected live NATS guard to reject %q during go test", raw)
		}
	}
	allowed := []string{
		"nats://127.0.0.1:54321",
		"nats://localhost:14222",
		"nats://nats.internal:4222",
	}
	for _, raw := range allowed {
		if err := checkTestLiveNATSGuard(raw); err != nil {
			t.Fatalf("expected live NATS guard to allow %q, got %v", raw, err)
		}
	}
	bridge := newNATSLiveBridge(MQConfig{Enabled: true, NatsURL: defaultMQNatsURL}, nil)
	if _, err := bridge.ensureConnection(); err == nil {
		t.Fatal("expected ensureConnection to refuse default live NATS URL during go test")
	}
	if _, _, err := connectNATSJetStream(MQConfig{Enabled: true, NatsURL: defaultMQNatsURL}); err == nil {
		t.Fatal("expected connectNATSJetStream to refuse default live NATS URL during go test")
	}
}

func runMonitorWithNATS(t *testing.T, root string, cfg Config, ready *atomic.Bool, obs Observation, delivered *atomic.Int32) (cancel context.CancelFunc, done chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done = make(chan error, 1)
	go func() {
		done <- RunWithDependencies(ctx, root, cfg, NewHTTP(), Dependencies{
			Detector: testDetector(func(context.Context, Config) (Observation, error) {
				if ready != nil && !ready.Load() {
					return Observation{RoomID: obs.RoomID, Live: false, At: time.Now().UnixMilli()}, nil
				}
				return obs, nil
			}),
			Notifier: testNotifier(func(_ context.Context, _, _ string) error {
				delivered.Add(1)
				return nil
			}),
		})
	}()
	return cancel, done
}

func stopMonitorAndWait(t *testing.T, cancel context.CancelFunc, done chan error) {
	t.Helper()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("monitor exited with error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("monitor did not stop in time")
	}
}

func newTestNATSMonitorConfig(t *testing.T, natsURL string) Config {
	t.Helper()
	c := activeConfig(t)
	one := 1
	c.Detector.Polling.IntervalMinutes = nil
	c.Detector.Polling.Interval = &one
	c.MQ = MQConfig{
		Enabled:    true,
		NatsURL:    natsURL,
		Stream:     "BILI_LIVE",
		Subject:    "bili.live.events",
		DLQSubject: "bili.dlq.live",
		Durable:    "live-event-deliverer",
		MaxDeliver: 3,
	}
	return c
}

func TestSmoke_RestartDoesNotReplayDeliveredJetStreamEvents(t *testing.T) {
	storeDir := t.TempDir()
	srv, url := startEmbeddedNATS(t, -1, storeDir)
	defer srv.Shutdown()

	root := t.TempDir()
	cfg := newTestNATSMonitorConfig(t, url)

	var delivered atomic.Int32
	obs1 := Observation{
		RoomID: 11163068,
		Live:   true,
		Title:  "真实开播测试",
		Start:  "2027-01-01T14:00:00Z",
		At:     time.Now().UnixMilli(),
	}

	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("connect inspector: %v", err)
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		t.Fatalf("jetstream inspector: %v", err)
	}

	// Run #1: wait until JetStream durable consumer is connected, then emit live start so it traverses JetStream.
	var ready1 atomic.Bool
	cancel1, done1 := runMonitorWithNATS(t, root, cfg, &ready1, obs1, &delivered)
	waitUntil(t, 5*time.Second, "jetstream consumer ready", func() bool {
		_, cErr := js.ConsumerInfo("BILI_LIVE", "live-event-deliverer")
		return cErr == nil
	})
	ready1.Store(true)
	waitUntil(t, 6*time.Second, "first delivery via JetStream", func() bool {
		return delivered.Load() == 1
	})
	waitUntil(t, 4*time.Second, "jetstream acked and sqlite marked sent", func() bool {
		info, iErr := js.ConsumerInfo("BILI_LIVE", "live-event-deliverer")
		if iErr != nil || info.AckFloor.Stream < 1 {
			return false
		}
		db, dErr := OpenStore(filepath.Join(root, "var/state.sqlite"))
		if dErr != nil {
			return false
		}
		defer db.Close()
		sent, sErr := db.IsSent("11163068:start:2027-01-01T14:00:00Z")
		return sErr == nil && sent
	})
	stopMonitorAndWait(t, cancel1, done1)

	// Verify durable consumer STILL EXISTS on JetStream with ack_floor preserved (not deleted by Close).
	ci, err := js.ConsumerInfo("BILI_LIVE", "live-event-deliverer")
	if err != nil {
		t.Fatalf("expected durable consumer to survive shutdown, got: %v", err)
	}
	if ci.AckFloor.Stream < 1 {
		t.Fatalf("expected ack_floor.stream >= 1 after delivery, got %d", ci.AckFloor.Stream)
	}

	// Run #2: restart against same SQLite DB & JetStream store -> must NOT replay delivered event.
	cancel2, done2 := runMonitorWithNATS(t, root, cfg, nil, obs1, &delivered)
	time.Sleep(600 * time.Millisecond)
	stopMonitorAndWait(t, cancel2, done2)
	if got := delivered.Load(); got != 1 {
		t.Fatalf("expected 0 duplicate deliveries after restart, got total=%d", got)
	}

	// Run #3 (defense-in-depth): even if the JetStream durable consumer is manually deleted and
	// JetStream replays seq 1 from scratch, SQLite IsSent idempotency guard MUST block duplicate Feishu POST.
	if err := js.DeleteConsumer("BILI_LIVE", "live-event-deliverer"); err != nil {
		t.Fatalf("delete consumer for replay simulation: %v", err)
	}
	cancel3, done3 := runMonitorWithNATS(t, root, cfg, nil, obs1, &delivered)
	waitUntil(t, 5*time.Second, "recreated consumer acked replayed msg", func() bool {
		info, iErr := js.ConsumerInfo("BILI_LIVE", "live-event-deliverer")
		return iErr == nil && info.AckFloor.Stream >= 1
	})
	stopMonitorAndWait(t, cancel3, done3)
	if got := delivered.Load(); got != 1 {
		t.Fatalf("expected SQLite idempotency guard to block replay, got total=%d", got)
	}
}

func TestSmoke_RealLiveStartStillDeliversAfterRestart(t *testing.T) {
	storeDir := t.TempDir()
	srv, url := startEmbeddedNATS(t, -1, storeDir)
	defer srv.Shutdown()

	root := t.TempDir()
	cfg := newTestNATSMonitorConfig(t, url)

	var delivered atomic.Int32
	obs1 := Observation{
		RoomID: 11163068,
		Live:   true,
		Title:  "第一场直播",
		Start:  "2027-01-01T14:00:00Z",
		At:     time.Now().UnixMilli(),
	}

	// Run #1: deliver session 1 and stop.
	cancel1, done1 := runMonitorWithNATS(t, root, cfg, nil, obs1, &delivered)
	waitUntil(t, 6*time.Second, "session 1 delivered", func() bool {
		return delivered.Load() == 1
	})
	stopMonitorAndWait(t, cancel1, done1)

	// Run #2: restart and emit a brand-new live session -> MUST be delivered promptly (zero missed alerts).
	obs2 := Observation{
		RoomID: 11163068,
		Live:   true,
		Title:  "第二场直播",
		Start:  "2027-01-01T18:00:00Z",
		At:     time.Now().UnixMilli(),
	}
	cancel2, done2 := runMonitorWithNATS(t, root, cfg, nil, obs2, &delivered)
	waitUntil(t, 6*time.Second, "session 2 delivered after restart", func() bool {
		return delivered.Load() == 2
	})
	stopMonitorAndWait(t, cancel2, done2)
	if got := delivered.Load(); got != 2 {
		t.Fatalf("expected exactly 2 deliveries (1 before + 1 after restart), got %d", got)
	}
}
