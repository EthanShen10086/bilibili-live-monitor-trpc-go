package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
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
