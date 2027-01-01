package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

func startEmbeddedNATSWithToken(t *testing.T, token string) (*natsserver.Server, string) {
	t.Helper()
	opts := &natsserver.Options{
		Host:          "127.0.0.1",
		Port:          -1,
		JetStream:     true,
		StoreDir:      t.TempDir(),
		Authorization: token,
	}
	srv, err := natsserver.NewServer(opts)
	if err != nil {
		t.Fatalf("new nats server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(5 * time.Second) {
		srv.Shutdown()
		t.Fatal("nats server not ready")
	}
	t.Cleanup(srv.Shutdown)
	return srv, srv.ClientURL()
}

func TestMQConfigAuthTokenAndTLSValidation(t *testing.T) {
	t.Setenv("NATS_AUTH_TOKEN", "env-secret-tok")
	cfg := MQConfig{Enabled: true}
	if got := cfg.effectiveToken(); got != "env-secret-tok" {
		t.Fatalf("expected env fallback token, got %q", got)
	}
	cfg.Token = "explicit-tok"
	if got := cfg.effectiveToken(); got != "explicit-tok" {
		t.Fatalf("expected explicit token, got %q", got)
	}

	// Missing TLS CA file fails validation and dialOptions
	cfg.TLSCAFile = filepath.Join(t.TempDir(), "missing-ca.pem")
	if err := cfg.validate(); err == nil {
		t.Fatal("expected validate error for missing tls_ca_file")
	}
	if _, err := cfg.dialOptions(); err == nil {
		t.Fatal("expected dialOptions error for missing tls_ca_file")
	}

	// Existing file passes validation
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, []byte("dummy"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.TLSCAFile = caFile
	if err := cfg.validate(); err != nil {
		t.Fatalf("expected valid config with existing ca file, got %v", err)
	}

	// Embedded NATS server with token auth connects using NATS_AUTH_TOKEN env fallback
	_, url := startEmbeddedNATSWithToken(t, "cluster-token-42")
	t.Setenv("NATS_AUTH_TOKEN", "cluster-token-42")
	authCfg := MQConfig{
		Enabled:    true,
		NatsURL:    url,
		Stream:     "BILI_LIVE_AUTH",
		Subject:    "bili.live.auth.events",
		DLQSubject: "bili.dlq.auth.live",
		Durable:    "auth-deliverer",
		MaxDeliver: 2,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bridge := newNATSLiveBridge(authCfg, nil)
	bridge.Start(ctx)
	defer bridge.Close()
	deadline := time.Now().Add(4 * time.Second)
	for !bridge.Connected() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !bridge.Connected() {
		t.Fatal("bridge did not connect to token-authenticated NATS")
	}
}

func TestDLQListAndReplaySQLiteAndNATS(t *testing.T) {
	root := t.TempDir()
	db, err := OpenStore(filepath.Join(root, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if _, err := db.Observe(Observation{RoomID: 1616, Live: true, Start: "s1", At: now.UnixMilli()}, false, 30); err != nil {
		t.Fatal(err)
	}
	job, err := db.Due(now.Add(time.Second))
	if err != nil || job == nil {
		t.Fatalf("expected due job: %v %v", job, err)
	}
	if err := db.Failed(job, &RemoteError{Service: "Feishu", Code: "token=supersecret123", Retry: false}, now); err != nil {
		t.Fatal(err)
	}
	db.Close()

	// Embedded NATS with a DLQ message
	_, url := startEmbeddedNATSWithToken(t, "")
	mqCfg := MQConfig{
		Enabled:    true,
		NatsURL:    url,
		Stream:     "BILI_LIVE_DLQ",
		Subject:    "bili.live.dlqtest.events",
		DLQSubject: "bili.dlq.dlqtest.live",
		Durable:    "dlqtest-deliverer",
		MaxDeliver: 2,
	}
	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.AddStream(&nats.StreamConfig{
		Name:     mqCfg.Stream,
		Subjects: []string{mqCfg.Subject, mqCfg.DLQSubject},
	}); err != nil {
		t.Fatal(err)
	}
	dlqEnv := mqLiveDLQEnvelope{
		mqLiveEnvelope: mqLiveEnvelope{
			EventKey:  "evt-1",
			JobKey:    "job-1",
			Kind:      "live_start",
			RoomID:    1616,
			Notice:    Notice{Key: "evt-1", Observation: Observation{RoomID: 1616, Live: true}},
			CreatedAt: now.UnixMilli(),
		},
		Attempts: 2,
		Error:    "Feishu failed webhook https://open.feishu.cn/open-apis/bot/v2/hook/secret999",
		FailedAt: now.UTC(),
	}
	raw, _ := json.Marshal(dlqEnv)
	if _, err := js.Publish(mqCfg.DLQSubject, raw); err != nil {
		t.Fatal(err)
	}

	c := testConfig(t)
	c.MQ = mqCfg

	// List both SQLite and NATS DLQ
	listed, err := ListDLQ(context.Background(), root, c, 20)
	if err != nil {
		t.Fatalf("ListDLQ: %v", err)
	}
	if len(listed.SQLite) != 1 || len(listed.NATS) != 1 || listed.Total != 2 {
		t.Fatalf("unexpected ListDLQ: %+v", listed)
	}
	if strings.Contains(listed.SQLite[0].LastError, "supersecret123") || strings.Contains(listed.NATS[0].LastError, "secret999") {
		t.Fatalf("DLQ listing leaked secret: %+v", listed)
	}

	// Replay both
	replayed, err := ReplayDLQ(context.Background(), root, c, "", 20)
	if err != nil {
		t.Fatalf("ReplayDLQ: %v", err)
	}
	if replayed.SQLiteReplayed != 1 || replayed.NATSReplayed != 1 || replayed.TotalReplayed != 2 {
		t.Fatalf("unexpected ReplayDLQ: %+v", replayed)
	}

	// Both DLQs now empty
	after, err := ListDLQ(context.Background(), root, c, 20)
	if err != nil {
		t.Fatal(err)
	}
	if after.Total != 0 {
		t.Fatalf("expected 0 DLQ items after replay, got %+v", after)
	}

	// Unreachable NATS reports NATSError without failing SQLite listing
	c.MQ.NatsURL = "nats://127.0.0.1:1"
	degraded, err := ListDLQ(context.Background(), root, c, 20)
	if err != nil || degraded.NATSError == "" {
		t.Fatalf("expected graceful NATSError, got %+v err=%v", degraded, err)
	}
}

func TestCLISubcommandsAndOptions(t *testing.T) {
	opts, err := ParseOptions([]string{"--root", "/tmp", "--side", "local", "--managed", "local", "--probe", "--official-auth", "status"})
	if err != nil || opts.Side != "local" || opts.Managed != "local" || !opts.Probe || !opts.OfficialAuth || len(opts.Args) != 1 {
		t.Fatalf("ParseOptions mismatch: %+v err=%v", opts, err)
	}
	if _, err := ParseOptions([]string{"--root"}); err == nil {
		t.Fatal("expected error for missing option value")
	}

	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "config.yaml"), []byte(testBaselineConfigYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FEISHU_WEBHOOK", "https://open.feishu.cn/open-apis/bot/v2/hook/fake")
	t.Setenv("FEISHU_WEBHOOK_SECRET", "test-secret")

	// help
	if err := CLI(context.Background(), Options{Root: root, Args: []string{"help"}}); err != nil {
		t.Fatalf("cli help: %v", err)
	}
	// unknown command
	if err := CLI(context.Background(), Options{Root: root, Args: []string{"no-such-cmd"}}); err == nil {
		t.Fatal("expected unknown command error")
	}
	// check-config
	if err := CLI(context.Background(), Options{Root: root, Args: []string{"check-config"}}); err != nil {
		t.Fatalf("cli check-config: %v", err)
	}
	// status (before running)
	if err := CLI(context.Background(), Options{Root: root, Args: []string{"status"}}); err != nil {
		t.Fatalf("cli status: %v", err)
	}
	// retry-failed
	if err := CLI(context.Background(), Options{Root: root, Args: []string{"retry-failed"}}); err != nil {
		t.Fatalf("cli retry-failed: %v", err)
	}
	// dlq list & replay
	if err := CLI(context.Background(), Options{Root: root, Args: []string{"dlq", "list", "--limit", "10"}}); err != nil {
		t.Fatalf("cli dlq list: %v", err)
	}
	if err := CLI(context.Background(), Options{Root: root, Args: []string{"dlq", "replay", "--limit", "10"}}); err != nil {
		t.Fatalf("cli dlq replay: %v", err)
	}
	if err := CLI(context.Background(), Options{Root: root, Args: []string{"dlq"}}); err == nil {
		t.Fatal("expected dlq usage error")
	}
	if err := CLI(context.Background(), Options{Root: root, Args: []string{"dlq", "list", "--limit", "bad"}}); err == nil {
		t.Fatal("expected invalid --limit error")
	}
	// confirm-start is supported only on macOS.
	confirmErr := CLI(context.Background(), Options{Root: root, Args: []string{"confirm-start"}})
	if runtime.GOOS == "darwin" {
		if confirmErr != nil {
			t.Fatalf("cli confirm-start: %v", confirmErr)
		}
	} else if confirmErr == nil || !strings.Contains(confirmErr.Error(), "boot confirmation requires macOS") {
		t.Fatalf("expected confirm-start to reject non-macOS platform, got %v", confirmErr)
	}
	// backup & restore
	backupFile := filepath.Join(t.TempDir(), "backup.sqlite")
	if err := CLI(context.Background(), Options{Root: root, Args: []string{"backup", backupFile}}); err != nil {
		t.Fatalf("cli backup: %v", err)
	}
	restoreRoot := t.TempDir()
	if err := os.WriteFile(filepath.Join(restoreRoot, "config.yaml"), []byte(testBaselineConfigYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := CLI(context.Background(), Options{Root: restoreRoot, Args: []string{"restore", backupFile}}); err != nil {
		t.Fatalf("cli restore: %v", err)
	}
	// healthcheck with fresh status
	now := time.Now()
	st := Status{Running: true, State: "watching", Updated: now.UnixMilli(), Progress: now.UnixMilli(), NotificationState: "healthy"}
	if err := AtomicJSON(filepath.Join(root, "var/status.json"), st); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"live", "ready", "business"} {
		if err := CLI(context.Background(), Options{Root: root, Args: []string{"healthcheck", kind}}); err != nil {
			t.Fatalf("cli healthcheck %s: %v", kind, err)
		}
	}
	if err := CLI(context.Background(), Options{Root: root, Args: []string{"healthcheck", "invalid"}}); err == nil {
		t.Fatal("expected invalid healthcheck kind error")
	}
	// state-export & set-active
	if err := CLI(context.Background(), Options{Root: root, Args: []string{"state-export"}}); err != nil {
		t.Fatalf("cli state-export: %v", err)
	}
	// PrepareRun validates deployment.active
	if _, err := PrepareRun(context.Background(), Options{Root: root, Managed: "local"}); err != nil {
		t.Fatalf("PrepareRun local: %v", err)
	}
	if _, err := PrepareRun(context.Background(), Options{Root: root, Managed: "cloud"}); err == nil {
		t.Fatal("expected PrepareRun mismatch for cloud")
	}
	if !strings.Contains(Quote("a'b"), "a'\\''b") {
		t.Fatalf("unexpected Quote output: %s", Quote("a'b"))
	}
}

func TestOpenWorkerResourcesRollbackOnRepoError(t *testing.T) {
	c := activeConfig(t)
	root := t.TempDir()
	_, err := openWorkerResources(context.Background(), root, c, NewHTTP(), Dependencies{
		OpenRepository: func(context.Context, string, Config) (Repository, error) {
			return nil, errors.New("repo open failed")
		},
	})
	if err == nil {
		t.Fatal("expected repo error")
	}
	// Lock must have been rolled back so acquiring again succeeds.
	release, err := Lock(root, "instance")
	if err != nil {
		t.Fatalf("lock leaked after rollback: %v", err)
	}
	release()
}
