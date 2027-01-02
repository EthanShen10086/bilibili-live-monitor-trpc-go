package monitor

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

func TestAwaitApprovalPromptPaths(t *testing.T) {
	orig := runApprovalCommand
	t.Cleanup(func() { runApprovalCommand = orig })

	c := testConfig(t)

	t.Run("approved", func(t *testing.T) {
		root := t.TempDir()
		_ = os.MkdirAll(filepath.Join(root, "var"), 0o700)
		runApprovalCommand = func(context.Context, string, ...string) (string, error) {
			return "启用", nil
		}
		if err := awaitApproval(context.Background(), root, c, "boot-approve-1"); err != nil {
			t.Fatalf("expected approval to succeed, got %v", err)
		}
		a := ReadApproval(root)
		if a.Decision != "approved" || a.Boot != "boot-approve-1" {
			t.Fatalf("unexpected approval: %+v", a)
		}
	})

	t.Run("declined_then_cancel", func(t *testing.T) {
		root := t.TempDir()
		_ = os.MkdirAll(filepath.Join(root, "var"), 0o700)
		runApprovalCommand = func(context.Context, string, ...string) (string, error) {
			return "暂不启用", nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		if err := awaitApproval(ctx, root, c, "boot-decline-1"); err == nil {
			t.Fatal("expected ctx deadline error after decline")
		}
		a := ReadApproval(root)
		if a.Decision != "declined" {
			t.Fatalf("expected declined, got %+v", a)
		}
	})

	t.Run("cancel_during_prompt", func(t *testing.T) {
		root := t.TempDir()
		_ = os.MkdirAll(filepath.Join(root, "var"), 0o700)
		runApprovalCommand = func(ctx context.Context, _ string, _ ...string) (string, error) {
			<-ctx.Done()
			return "", ctx.Err()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		if err := awaitApproval(ctx, root, c, "boot-cancel-1"); err == nil {
			t.Fatal("expected ctx error during prompt")
		}
	})
}

func TestOfficialStartAndWorkerLoopWithLocalWSS(t *testing.T) {
	origDialer := officialDialer
	t.Cleanup(func() { officialDialer = origDialer })
	officialDialer = websocket.Dialer{
		HandshakeTimeout: 5 * time.Second,
		TLSClientConfig:  &tls.Config{InsecureSkipVerify: true},
	}

	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	wsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
		_ = conn.WriteMessage(websocket.BinaryMessage, frame(8, []byte("{\"code\":0}")))
		_ = conn.WriteMessage(websocket.BinaryMessage, frame(3, []byte{0, 0, 0, 1}))
		ev := "{\"cmd\":\"LIVE_OPEN_PLATFORM_LIVE_START\",\"data\":{\"room_id\":1616,\"title\":\"WSS Live\",\"timestamp\":1700000000}}"
		_ = conn.WriteMessage(websocket.BinaryMessage, frame(5, []byte(ev)))
		time.Sleep(150 * time.Millisecond)
	}))
	defer wsSrv.Close()
	wssURL := "wss" + strings.TrimPrefix(wsSrv.URL, "https")

	c := testConfig(t)
	c.Detector.Mode = "official"
	c.Detector.Official.AppID = "TEST_WSS_APP_ID"
	c.Detector.Official.KeyID = "TEST_WSS_KEY_ID"
	c.Detector.Official.KeySecret = "TEST_WSS_KEY_SECRET"
	c.Detector.Official.Anchor = "TEST_WSS_ANCHOR"
	t.Setenv("TEST_WSS_APP_ID", "12345")
	t.Setenv("TEST_WSS_KEY_ID", "kid")
	t.Setenv("TEST_WSS_KEY_SECRET", "ksec")
	t.Setenv("TEST_WSS_ANCHOR", "anchor")

	startResp, _ := json.Marshal(map[string]any{
		"code": 0,
		"data": map[string]any{
			"game_info":      map[string]any{"game_id": "game-1"},
			"anchor_info":    map[string]any{"room_id": c.Subscription.RoomID},
			"websocket_info": map[string]any{"auth_body": "{\"uid\":1}", "wss_link": []string{wssURL}},
		},
	})
	h := NewHTTP()
	h.Client.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		rec.Header().Set("Content-Type", "application/json")
		_, _ = rec.Write(startResp)
		return rec.Result(), nil
	})

	root := t.TempDir()
	_ = os.MkdirAll(filepath.Join(root, "var"), 0o700)
	db, err := OpenStore(filepath.Join(root, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	tr := startTranscriptDispatcher(context.Background(), c, noopTranscript{})
	t.Cleanup(func() { tr.Close() })

	w := &workerLoop{
		root:        root,
		c:           c,
		h:           h,
		db:          db,
		transcripts: tr,
		deps: Dependencies{
			Detector: detectorFunc(func(context.Context, Config) (Observation, error) {
				return Observation{RoomID: c.Subscription.RoomID, Live: true, Start: "2027-01-01T00:00:00Z", At: time.Now().UnixMilli(), Title: "init"}, nil
			}),
			Clock:    realClock{},
			Observer: noopObserver{},
		},
		writer: newStatusReporter(filepath.Join(root, "var/status.json")),
		s:      Status{PID: os.Getpid(), Host: "test", Running: true, State: "starting", Mode: "official", HeartbeatSeconds: 10},
	}

	skip, err := w.startOfficial(context.Background(), true)
	if err != nil || skip || w.official == nil || w.s.State != "healthy" {
		t.Fatalf("startOfficial WSS failed: skip=%v err=%v state=%s", skip, err, w.s.State)
	}
	time.Sleep(60 * time.Millisecond)
	w.drainOfficial(context.Background(), true)
	_ = w.cleanupOfficial()
}

func TestOpenPostgresWithStubDriver(t *testing.T) {
	origOpen := openPostgresSQL
	t.Cleanup(func() { openPostgresSQL = origOpen })

	pgStubOnce.Do(func() { sql.Register("lm_pg_stub", pgStubDriver{}) })
	c := testConfig(t)
	c.Platform.Storage = "postgres"
	c.Platform.SubscriptionID = "sub-open-1"
	c.Platform.Postgres.DSNEnv = "TEST_STUB_PG_DSN"
	t.Setenv("TEST_STUB_PG_DSN", "stub-dsn")

	migBytes, err := os.ReadFile("migrations/001_platform.sql")
	if err != nil {
		t.Fatal(err)
	}
	migSum := fmt.Sprintf("%x", sha256.Sum256(migBytes))

	openPostgresSQL = func(_, _ string) (*sql.DB, error) {
		pgStubMu.Lock()
		pgStubSeq++
		dsn := fmt.Sprintf("open-ok-%d", pgStubSeq)
		pgStubReg[dsn] = &pgStubHandler{steps: []pgStubStep{
			{match: "pg_advisory_xact_lock"},
			{match: "CREATE TABLE IF NOT EXISTS lm_schema_migrations"},
			{match: "SELECT version,checksum FROM lm_schema_migrations", rows: [][]driver.Value{{int64(1), migSum}}},
			{match: "INSERT INTO lm_scopes"},
			{match: "SELECT room,binding FROM lm_scopes", rows: [][]driver.Value{{c.Subscription.RoomID, subscriptionBinding(c)}}},
			{match: "ALTER TABLE lm_observations"},
		}}
		pgStubMu.Unlock()
		return sql.Open("lm_pg_stub", dsn)
	}
	s, err := OpenPostgres(context.Background(), c)
	if err != nil {
		t.Fatalf("OpenPostgres stub happy path failed: %v", err)
	}
	_ = s.Close()

	openPostgresSQL = func(_, _ string) (*sql.DB, error) {
		pgStubMu.Lock()
		pgStubSeq++
		dsn := fmt.Sprintf("open-mismatch-%d", pgStubSeq)
		pgStubReg[dsn] = &pgStubHandler{steps: []pgStubStep{
			{match: "pg_advisory_xact_lock"},
			{match: "CREATE TABLE IF NOT EXISTS lm_schema_migrations"},
			{match: "SELECT version,checksum FROM lm_schema_migrations", rows: [][]driver.Value{{int64(1), migSum}}},
			{match: "INSERT INTO lm_scopes"},
			{match: "SELECT room,binding FROM lm_scopes", rows: [][]driver.Value{{int64(999999), "other-binding"}}},
		}}
		pgStubMu.Unlock()
		return sql.Open("lm_pg_stub", dsn)
	}
	if _, err := OpenPostgres(context.Background(), c); err == nil || !strings.Contains(err.Error(), "already bound") {
		t.Fatalf("expected scope mismatch error, got %v", err)
	}

	openPostgresSQL = func(_, _ string) (*sql.DB, error) { return nil, errors.New("bad driver") }
	if _, err := OpenPostgres(context.Background(), c); err == nil {
		t.Fatal("expected sql.Open error")
	}
}

func TestMQBridgeHandleMessageAndNATSDLQListReplay(t *testing.T) {
	opts := &natsserver.Options{
		Host:      "127.0.0.1",
		Port:      -1,
		JetStream: true,
		StoreDir:  t.TempDir(),
	}
	ns, err := natsserver.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	go ns.Start()
	if !ns.ReadyForConnections(5 * time.Second) {
		t.Fatal("embedded nats not ready")
	}
	t.Cleanup(ns.Shutdown)

	mqCfg := MQConfig{
		Enabled:    true,
		NatsURL:    ns.ClientURL(),
		Stream:     "BILI_TEST_DLQ_BOOST",
		Subject:    "bili.test.dlq.events",
		DLQSubject: "bili.test.dlq.dead",
		Durable:    "dlq-boost-consumer",
		MaxDeliver: 2,
	}
	b := newNATSLiveBridge(mqCfg, noopObserver{})
	b.retryDelay = 20 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	b.RegisterHandler(1616, func(context.Context, mqLiveEnvelope) error {
		return &RemoteError{"Feishu", "19021", false}
	})
	b.Start(ctx)
	defer b.Close()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && !b.Connected() {
		time.Sleep(20 * time.Millisecond)
	}
	if !b.Connected() {
		t.Fatal("bridge did not connect")
	}

	env := mqLiveEnvelope{
		EventKey: "ev-dlq-1",
		JobKey:   "1616:start:dlq1",
		Kind:     "start",
		RoomID:   1616,
		Notice:   Notice{Key: "1616:start:dlq1", Observation: Observation{RoomID: 1616, Live: true, Title: "DLQ Test"}},
	}
	if err := b.Publish(ctx, env); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	nc, err := nats.Connect(ns.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.Publish(mqCfg.Subject, []byte("{not-json")); err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	_ = os.MkdirAll(filepath.Join(root, "var"), 0o700)
	c := testConfig(t)
	c.MQ = mqCfg
	var listed DLQListResult
	for i := 0; i < 40; i++ {
		listed, err = ListDLQ(ctx, root, c, 10)
		if err == nil && len(listed.NATS) >= 2 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil || len(listed.NATS) < 2 {
		t.Fatalf("expected >=2 NATS DLQ entries, got %+v err=%v", listed, err)
	}

	b.RegisterHandler(1616, func(context.Context, mqLiveEnvelope) error { return nil })
	replayed, err := ReplayDLQ(ctx, root, c, "1616:start:dlq1", 10)
	if err != nil || replayed.NATSReplayed != 1 {
		t.Fatalf("expected 1 NATS DLQ replayed, got %+v err=%v", replayed, err)
	}
}
