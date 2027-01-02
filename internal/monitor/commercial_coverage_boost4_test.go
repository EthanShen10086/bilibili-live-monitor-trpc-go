package monitor

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"gopkg.in/yaml.v3"
)

func TestRoomsYAMLAndMultiRoomSupervisedWithMQ(t *testing.T) {
	// Invalid room YAML node types
	var rs RoomSpec
	if err := yaml.Unmarshal([]byte("[1, 2]"), &rs); err == nil {
		t.Fatal("expected error for sequence room entry")
	}
	if err := yaml.Unmarshal([]byte("room_id: not-a-number"), &rs); err == nil {
		t.Fatal("expected error for invalid room mapping")
	}

	// Too many rooms (> maxRooms)
	c := testConfig(t)
	for i := 1; i <= maxRooms+2; i++ {
		c.Subscription.RoomIDs = append(c.Subscription.RoomIDs, int64(1000+i))
	}
	if _, err := c.roomTargets(); err == nil || !strings.Contains(err.Error(), "at most") {
		t.Fatalf("expected maxRooms error, got %v", err)
	}

	// RunSupervised with invalid room config returns error immediately
	if err := RunSupervised(context.Background(), t.TempDir(), c, NewHTTP(), Dependencies{}); err == nil {
		t.Fatal("expected RunSupervised error for too many rooms")
	}

	// Multi-room RunSupervised with embedded NATS MQ enabled + quick cancel
	opts := &natsserver.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir()}
	ns, err := natsserver.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	go ns.Start()
	if !ns.ReadyForConnections(5 * time.Second) {
		t.Fatal("nats not ready")
	}
	t.Cleanup(ns.Shutdown)

	root := t.TempDir()
	_ = os.MkdirAll(filepath.Join(root, "var"), 0o700)
	c2 := testConfig(t)
	c2.Subscription.Rooms = []RoomSpec{{RoomID: 1616, Alias: "main"}, {RoomID: 1617, Alias: "second"}}
	c2.MQ = MQConfig{
		Enabled:    true,
		NatsURL:    ns.ClientURL(),
		Stream:     "BILI_TEST_MULTI_SUP",
		Subject:    "bili.test.multi.events",
		DLQSubject: "bili.test.multi.dlq",
		Durable:    "multi-sup-deliverer",
		MaxDeliver: 2,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_ = RunSupervised(ctx, root, c2, NewHTTP(), Dependencies{
		Detector: detectorFunc(func(context.Context, Config) (Observation, error) {
			return Observation{RoomID: 1616, Live: false, At: time.Now().UnixMilli()}, nil
		}),
		Observer: noopObserver{},
	})
}

func TestOpenRunBackendsErrorRollback(t *testing.T) {
	root := t.TempDir()
	_ = os.MkdirAll(filepath.Join(root, "var"), 0o700)
	c := testConfig(t)
	c.Platform.Cache = "redis"
	c.Platform.Redis.URLEnv = "TEST_RB_REDIS"
	t.Setenv("TEST_RB_REDIS", "redis://127.0.0.1:6379/0")
	t.Setenv("FEISHU_WEBHOOK", "https://open.feishu.cn/open-apis/bot/v2/hook/test-rb")
	t.Setenv("FEISHU_WEBHOOK_SECRET", "sec")

	// OpenCache error rolls back repository
	err := RunWithDependencies(context.Background(), root, c, NewHTTP(), Dependencies{
		OpenCache: func(Config) (Cache, error) { return nil, errors.New("cache boom") },
	})
	if err == nil || !strings.Contains(err.Error(), "cache boom") {
		t.Fatalf("expected cache boom, got %v", err)
	}

	// OpenQueue error rolls back repository and cache
	cQ := testConfig(t)
	cQ.Deployment.Active = "cloud"
	cQ.Platform.Storage = "postgres"
	cQ.Platform.SubscriptionID = "sub-rb"
	cQ.Platform.Postgres.DSNEnv = "TEST_RB_PG"
	cQ.Platform.Queue = "redis_streams"
	cQ.Platform.Redis.URLEnv = "TEST_RB_REDIS"
	t.Setenv("TEST_RB_PG", "postgres://127.0.0.1:5432/db")
	db, err := OpenStore(filepath.Join(root, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	err = RunWithDependencies(context.Background(), root, cQ, NewHTTP(), Dependencies{
		OpenRepository: func(context.Context, string, Config) (Repository, error) { return db, nil },
		OpenQueue:      func(Config, Repository) (TaskQueue, error) { return nil, errors.New("queue boom") },
	})
	if err == nil || !strings.Contains(err.Error(), "queue boom") {
		t.Fatalf("expected queue boom, got %v", err)
	}
}

func TestCLIPlatformCommandsWithStubPostgres(t *testing.T) {
	origOpen := openPostgresSQL
	t.Cleanup(func() { openPostgresSQL = origOpen })
	pgStubOnce.Do(func() { sql.Register("lm_pg_stub", pgStubDriver{}) })

	migBytes, err := os.ReadFile("migrations/001_platform.sql")
	if err != nil {
		t.Fatal(err)
	}
	migSum := fmt.Sprintf("%x", sha256.Sum256(migBytes))

	root := t.TempDir()
	_ = os.MkdirAll(filepath.Join(root, "var"), 0o700)
	t.Setenv("TEST_CLI_PG_WH", "https://open.feishu.cn/open-apis/bot/v2/hook/pg")
	t.Setenv("TEST_CLI_PG_SEC", "sec")
	t.Setenv("TEST_CLI_PG_DSN", "stub-dsn")
	cfgYAML := "subscription:\n  room_id: 1616\ndetector:\n  mode: polling\n  polling:\n    interval_minutes: 1\n    notified_live_interval_minutes: 5\n    timeout_seconds: 5\nschedule:\n  timezone: Asia/Shanghai\n  weekdays: [1, 2, 3, 4, 5, 6, 7]\n  start: '00:00'\n  end: '24:00'\nnotification:\n  mode: feishu_group\n  pending_ttl_minutes: 30\n  group:\n    webhook_env: TEST_CLI_PG_WH\n    secret_env: TEST_CLI_PG_SEC\ndeployment:\n  active: cloud\nplatform:\n  storage: postgres\n  subscription_id: sub-cli-1\n  cache: memory\n  queue: database\n  role: both\n  postgres:\n    dsn_env: TEST_CLI_PG_DSN\n"
	if err := os.WriteFile(filepath.Join(root, "config.yaml"), []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(root)
	if err != nil {
		t.Fatal(err)
	}

	openPostgresSQL = func(_, _ string) (*sql.DB, error) {
		pgStubMu.Lock()
		pgStubSeq++
		dsn := fmt.Sprintf("cli-pg-%d", pgStubSeq)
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

	// platform-migrate via CLI
	if err := CLI(context.Background(), Options{Root: root, Args: []string{"platform-migrate"}}); err != nil {
		t.Fatalf("CLI platform-migrate failed: %v", err)
	}

	// platform-import-sqlite with nonexistent source root -> hits ImportSQLite error path
	if err := cliPlatformImportSQLite(context.Background(), Options{Root: root, Args: []string{"platform-import-sqlite", filepath.Join(t.TempDir(), "missing")}}, c); err == nil {
		t.Fatal("expected ImportSQLite error for missing source root")
	}

	// cliPlatformCheck with redis_streams on sqlite -> streams require postgres
	cBadStream := testConfig(t)
	cBadStream.Platform.Queue = "redis_streams"
	cBadStream.Platform.Redis.URLEnv = "TEST_CLI_REDIS"
	t.Setenv("TEST_CLI_REDIS", "redis://127.0.0.1:6379/0")
	t.Setenv(cBadStream.Notification.Group.Webhook, "https://open.feishu.cn/open-apis/bot/v2/hook/test-s")
	t.Setenv(cBadStream.Notification.Group.Secret, "s")
	if err := cliPlatformCheck(context.Background(), root, cBadStream); err == nil || !strings.Contains(err.Error(), "postgres") {
		t.Fatalf("expected streams require postgres error, got %v", err)
	}

	// CLI override set / status / clear + retry-failed + dlq list + status + healthcheck
	sqliteRoot := t.TempDir()
	_ = os.MkdirAll(filepath.Join(sqliteRoot, "var"), 0o700)
	sqliteYAML := strings.ReplaceAll(cfgYAML, "storage: postgres\n  subscription_id: sub-cli-1", "storage: sqlite")
	sqliteYAML = strings.ReplaceAll(sqliteYAML, "  postgres:\n    dsn_env: TEST_CLI_PG_DSN\n", "")
	if err := os.WriteFile(filepath.Join(sqliteRoot, "config.yaml"), []byte(sqliteYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"override", "set", "--duration", "1h", "--reason", "test"},
		{"override", "status"},
		{"override", "clear"},
		{"retry-failed"},
		{"dlq", "list", "--limit", "5"},
		{"status"},
	} {
		if err := CLI(context.Background(), Options{Root: sqliteRoot, Args: args}); err != nil {
			t.Fatalf("CLI %v failed: %v", args, err)
		}
	}
	if err := CLI(context.Background(), Options{Root: sqliteRoot, Args: []string{"healthcheck", "bogus"}}); err == nil {
		t.Fatal("expected error for bogus healthcheck")
	}
}

func TestNATSDLQCorruptPayloadAndNonMatchingReplay(t *testing.T) {
	opts := &natsserver.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir()}
	ns, err := natsserver.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	go ns.Start()
	if !ns.ReadyForConnections(5 * time.Second) {
		t.Fatal("nats not ready")
	}
	t.Cleanup(ns.Shutdown)

	nc, err := nats.Connect(ns.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	_, err = js.AddStream(&nats.StreamConfig{
		Name:     "BILI_TEST_DLQ_RAW",
		Subjects: []string{"bili.test.raw.events", "bili.test.raw.dlq"},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Publish raw non-JSON directly to DLQ subject to hit fallback sequence-key path
	if _, err := js.Publish("bili.test.raw.dlq", []byte("plain-corrupt-bytes")); err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	_ = os.MkdirAll(filepath.Join(root, "var"), 0o700)
	c := testConfig(t)
	c.MQ = MQConfig{
		Enabled:    true,
		NatsURL:    ns.ClientURL(),
		Stream:     "BILI_TEST_DLQ_RAW",
		Subject:    "bili.test.raw.events",
		DLQSubject: "bili.test.raw.dlq",
		Durable:    "raw-dlq-deliverer",
		MaxDeliver: 2,
	}
	listed, err := ListDLQ(context.Background(), root, c, 10)
	if err != nil || len(listed.NATS) != 1 || listed.NATS[0].Key == "" {
		t.Fatalf("expected 1 fallback NATS DLQ entry, got %+v err=%v", listed, err)
	}
	replayed, err := ReplayDLQ(context.Background(), root, c, "non-existent-key", 10)
	if err != nil || replayed.NATSReplayed != 0 {
		t.Fatalf("expected 0 replayed for non-matching key, got %+v err=%v", replayed, err)
	}
}
