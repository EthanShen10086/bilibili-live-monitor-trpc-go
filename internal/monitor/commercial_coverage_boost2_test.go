package monitor

import (
	"context"
	"encoding/base64"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestDeploymentLocalServiceLifecycleWithFakeLaunchctl(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("local launchctl lifecycle test runs on darwin")
	}
	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "var"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_DEP_WH", "https://open.feishu.cn/open-apis/bot/v2/hook/dep")
	t.Setenv("TEST_DEP_SEC", "sec")
	cfgYAML := `subscription:
  room_id: 1616
detector:
  mode: polling
  polling:
    interval_minutes: 1
    notified_live_interval_minutes: 5
    timeout_seconds: 5
schedule:
  timezone: Asia/Shanghai
  weekdays: [1, 2, 3, 4, 5, 6, 7]
  start: '00:00'
  end: '24:00'
notification:
  mode: feishu_group
  pending_ttl_minutes: 30
  group:
    webhook_env: TEST_DEP_WH
    secret_env: TEST_DEP_SEC
deployment:
  active: local
  local:
    confirm_each_boot: false
  cloud:
    ssh_host: dummy-host
    install_dir: /opt/dummy
platform:
  storage: sqlite
  cache: memory
  queue: database
  role: both
`
	if err := os.WriteFile(filepath.Join(root, "config.yaml"), []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	// Fake launchctl that toggles loaded state via a marker file
	stateFile := filepath.Join(fakeHome, "loaded")
	binDir := t.TempDir()
	launchctlScript := "#!/bin/sh\n" +
		"case \"$1\" in\n" +
		"  print) if [ -f " + stateFile + " ]; then echo 'pid = 999999'; exit 0; else exit 1; fi ;;\n" +
		"  bootstrap) touch " + stateFile + "; exit 0 ;;\n" +
		"  bootout) rm -f " + stateFile + "; exit 0 ;;\n" +
		"  enable|kickstart) exit 0 ;;\n" +
		"  *) exit 0 ;;\n" +
		"esac\n"
	if err := os.WriteFile(filepath.Join(binDir, "launchctl"), []byte(launchctlScript), 0o755); err != nil {
		t.Fatal(err)
	}
	sshScript := "#!/bin/sh\necho ok\nexit 0\n"
	if err := os.WriteFile(filepath.Join(binDir, "ssh"), []byte(sshScript), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

	ctx := context.Background()
	// Doctor before install -> error
	if _, err := Doctor(ctx, "local"); err == nil {
		t.Fatal("expected Doctor error before install")
	}
	// Install -> creates plist
	if err := Service(ctx, root, "local", "install"); err != nil {
		t.Fatalf("Service install failed: %v", err)
	}
	// Doctor after install -> ok
	if info, err := Doctor(ctx, "local"); err != nil || info["installed"] != true {
		t.Fatalf("Doctor after install failed: info=%v err=%v", info, err)
	}
	// Start (not yet loaded -> bootstrap)
	if err := Service(ctx, root, "local", "start"); err != nil {
		t.Fatalf("Service start failed: %v", err)
	}
	// Install while loaded -> refused
	if err := Service(ctx, root, "local", "install"); err == nil {
		t.Fatal("expected install refused while loaded")
	}
	// Start while already loaded -> kickstart
	if err := Service(ctx, root, "local", "start"); err != nil {
		t.Fatalf("Service start (already loaded) failed: %v", err)
	}
	// Health when status missing -> error
	if err := Service(ctx, root, "local", "health"); err == nil {
		t.Fatal("expected health error without status.json")
	}
	// Write healthy status + hold instance lock -> Health succeeds!
	host, _ := os.Hostname()
	now := time.Now().UnixMilli()
	st := Status{PID: os.Getpid(), Host: host, Running: true, State: "healthy", Mode: "polling", HeartbeatSeconds: 10, Progress: now, Updated: now}
	if err := AtomicJSON(filepath.Join(root, "var/status.json"), st); err != nil {
		t.Fatal(err)
	}
	// Without instance lock -> stale lock error
	if err := Health(ctx, root, "local"); err == nil || !strings.Contains(err.Error(), "no instance lock") {
		t.Fatalf("expected stale lock error, got %v", err)
	}
	release, err := Lock(root, "instance")
	if err != nil {
		t.Fatal(err)
	}
	if err := Health(ctx, root, "local"); err != nil {
		t.Fatalf("expected Health ok with lock, got %v", err)
	}
	// Recovery: PID mismatch (999999 != os.Getpid()) -> cleanly refused without killing anything!
	if _, err := Recovery(ctx, root, "local"); err == nil || !strings.Contains(err.Error(), "PID mismatch") {
		t.Fatalf("expected PID mismatch, got %v", err)
	}
	release()
	// Remove status.json so AssertStopped passes cleanly on stop
	_ = os.Remove(filepath.Join(root, "var/status.json"))

	// Stop -> bootout + AssertStopped
	if err := Service(ctx, root, "local", "stop"); err != nil {
		t.Fatalf("Service stop failed: %v", err)
	}

	// SetActive & Export & Import
	if err := SetActive(root, "invalid"); err == nil {
		t.Fatal("expected invalid active side error")
	}
	if err := cliSetActive(root, "cloud"); err != nil {
		t.Fatalf("cliSetActive cloud failed: %v", err)
	}
	if err := cliSetActive(root, "local"); err != nil {
		t.Fatalf("cliSetActive local failed: %v", err)
	}
	snap, err := Export(root)
	if err != nil || snap == "" {
		t.Fatalf("Export failed: %v", err)
	}
	if err := Import(root, base64.StdEncoding.EncodeToString([]byte("not-sqlite"))); err == nil {
		t.Fatal("expected Import invalid SQLite error")
	}
	if err := Import(root, snap); err != nil {
		t.Fatalf("Import valid snapshot failed: %v", err)
	}

	// Remote via fake ssh
	c, err := Load(root)
	if err != nil {
		t.Fatal(err)
	}
	out, err := Remote(ctx, c, []byte("cfg"), "check-import-config")
	if err != nil || out != "ok" {
		t.Fatalf("Remote via fake ssh failed: out=%q err=%v", out, err)
	}

	// CLI subcommands: help, service doctor, override, status, dlq list, healthcheck, unknown
	if err := CLI(ctx, Options{Root: root, Args: []string{"help"}}); err != nil {
		t.Fatalf("CLI help failed: %v", err)
	}
	if err := CLI(ctx, Options{Root: root, Side: "local", Args: []string{"service", "doctor"}}); err != nil {
		t.Fatalf("CLI service doctor failed: %v", err)
	}
	if err := CLI(ctx, Options{Root: root, Side: "bad", Args: []string{"service", "doctor"}}); err == nil {
		t.Fatal("expected error for --side bad")
	}
	if err := CLI(ctx, Options{Root: root, Side: "cloud", Args: []string{"service", "start"}}); err == nil {
		t.Fatal("expected active side differs error")
	}
	if err := CLI(ctx, Options{Root: root, Side: "cloud", Args: []string{"service", "verify-recovery"}}); err == nil {
		t.Fatal("expected active side differs error for verify-recovery")
	}
	if err := CLI(ctx, Options{Root: root, Args: []string{"unknown-subcommand"}}); err == nil {
		t.Fatal("expected error for unknown subcommand")
	}
	if _, err := ParseOptions([]string{"--root"}); err == nil {
		t.Fatal("expected error for missing option value")
	}

	// DeploySwitch error paths
	cPG := c
	cPG.Platform.Storage = "postgres"
	if err := DeploySwitch(ctx, root, cPG, "cloud"); err == nil {
		t.Fatal("expected postgres switch error")
	}
	if err := DeploySwitch(ctx, root, c, "mars"); err == nil {
		t.Fatal("expected invalid destination error")
	}
}

type failingDetector struct{ err error }

func (f failingDetector) Probe(context.Context, Config) (Observation, error) {
	return Observation{}, f.err
}

func TestWorkerLoopOfficialErrorPaths(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "var"), 0o700); err != nil {
		t.Fatal(err)
	}
	db, err := OpenStore(filepath.Join(root, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	c := testConfig(t)
	c.Detector.Mode = "official"
	c.Detector.Official.AppID = "TEST_WL_APP_ID"
	t.Setenv("TEST_WL_APP_ID", "bad-int")

	now := time.Now()
	w := &workerLoop{
		root:   root,
		c:      c,
		h:      NewHTTP(),
		db:     db,
		deps:   Dependencies{Detector: failingDetector{err: &RemoteError{"Bilibili", "500", true}}, Clock: realClock{}, Observer: noopObserver{}},
		writer: newStatusReporter(filepath.Join(root, "var/status.json")),
		s:      Status{PID: os.Getpid(), Host: "test", Running: true, State: "starting", Mode: "official", HeartbeatSeconds: 10},
	}

	// 1. Probe returns retryable error -> state=retrying
	skip, err := w.startOfficial(context.Background(), false)
	if err != nil || skip || w.s.State != "retrying" || w.blocked {
		t.Fatalf("unexpected retryable probe outcome: skip=%v err=%v state=%s blocked=%v", skip, err, w.s.State, w.blocked)
	}

	// 2. Probe succeeds, Official.Start returns non-retryable invalid_app_id -> state=blocked
	w.deps.Detector = detectorFunc(func(context.Context, Config) (Observation, error) {
		return Observation{RoomID: c.Subscription.RoomID, Live: false, At: now.UnixMilli()}, nil
	})
	skip, err = w.startOfficial(context.Background(), false)
	if err != nil || skip || w.s.State != "blocked" || !w.blocked {
		t.Fatalf("unexpected blocked official start outcome: skip=%v err=%v state=%s blocked=%v", skip, err, w.s.State, w.blocked)
	}

	// 3. drainOfficial: drains buffered event and handles Tick error
	off := NewOfficial(c, NewHTTP(), c.Subscription.RoomID)
	off.Events <- Observation{RoomID: c.Subscription.RoomID, Live: false, At: now.UnixMilli()}
	off.setError(&RemoteError{"Official", "socket_closed", true})
	w.official = off
	w.transcripts = startTranscriptDispatcher(context.Background(), c, noopTranscript{})
	t.Cleanup(func() { w.transcripts.Close() })
	w.drainOfficial(context.Background(), true)
	if w.official != nil {
		t.Fatal("expected official to be cleaned up after Tick error")
	}
}

type detectorFunc func(context.Context, Config) (Observation, error)

func (f detectorFunc) Probe(ctx context.Context, c Config) (Observation, error) { return f(ctx, c) }

func TestOpenPostgresAndSQLiteEdgeErrors(t *testing.T) {
	// OpenStore on a directory path fails
	if _, err := OpenStore(t.TempDir()); err == nil {
		t.Fatal("expected OpenStore error on directory path")
	}

	// OpenPostgres missing DSN env
	c := testConfig(t)
	c.Platform.Storage = "postgres"
	c.Platform.Postgres.DSNEnv = "TEST_MISSING_PG_DSN_ENV"
	if _, err := OpenPostgres(context.Background(), c); err == nil {
		t.Fatal("expected OpenPostgres error when DSN env missing")
	}

	// OpenPostgres unreachable DSN (fast timeout)
	t.Setenv("TEST_MISSING_PG_DSN_ENV", "postgres://user:pass@127.0.0.1:1/db?sslmode=disable")
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if _, err := OpenPostgres(ctx, c); err == nil {
		t.Fatal("expected OpenPostgres connection error")
	}

	// ListDLQ / ReplayDLQ with SQLite dead jobs + MQ disabled
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "var"), 0o700); err != nil {
		t.Fatal(err)
	}
	db, err := OpenStore(filepath.Join(root, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	cSQL := testConfig(t)
	cSQL.MQ.Enabled = false
	obs := Observation{RoomID: 1616, Live: true, Start: "2027-01-01T00:00:00Z", At: time.Now().UnixMilli(), Title: "dead-test"}
	_, err = db.Observe(obs, false, 30)
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.Due(time.Now())
	if err != nil || job == nil {
		t.Fatalf("Due failed: %v %v", job, err)
	}
	if err := db.Failed(job, &RemoteError{"Feishu", "permanent", false}, time.Now()); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	listed, err := ListDLQ(context.Background(), root, cSQL, 10)
	if err != nil || listed.Total != 1 {
		t.Fatalf("ListDLQ expected 1 dead job, got %+v err=%v", listed, err)
	}
	replayed, err := ReplayDLQ(context.Background(), root, cSQL, job.Key, 10)
	if err != nil || replayed.TotalReplayed != 1 {
		t.Fatalf("ReplayDLQ expected 1 replayed, got %+v err=%v", replayed, err)
	}
}

func TestDeploymentCloudServiceLifecycleWithFakeSystemctl(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("cloud systemctl lifecycle test runs on linux")
	}
	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "var"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_DEP_WH", "https://open.feishu.cn/open-apis/bot/v2/hook/cloud")
	t.Setenv("TEST_DEP_SEC", "sec")
	cfgYAML := "subscription:\n  room_id: 1616\ndetector:\n  mode: polling\n  polling:\n    interval_minutes: 1\n    notified_live_interval_minutes: 5\n    timeout_seconds: 5\nschedule:\n  timezone: Asia/Shanghai\n  weekdays: [1, 2, 3, 4, 5, 6, 7]\n  start: '00:00'\n  end: '24:00'\nnotification:\n  mode: feishu_group\n  pending_ttl_minutes: 30\n  group:\n    webhook_env: TEST_DEP_WH\n    secret_env: TEST_DEP_SEC\ndeployment:\n  active: cloud\n  cloud:\n    ssh_host: dummy-host\n    install_dir: /opt/dummy\nplatform:\n  storage: sqlite\n  cache: memory\n  queue: database\n  role: both\n"
	if err := os.WriteFile(filepath.Join(root, "config.yaml"), []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	stateFile := filepath.Join(fakeHome, "active")
	binDir := t.TempDir()
	systemctlScript := "#!/bin/sh\n" +
		"case \"$2\" in\n" +
		"  is-active) if [ -f " + stateFile + " ]; then exit 0; else exit 3; fi ;;\n" +
		"  start|restart|enable) touch " + stateFile + "; exit 0 ;;\n" +
		"  stop|disable) rm -f " + stateFile + "; exit 0 ;;\n" +
		"  show) echo 999999; exit 0 ;;\n" +
		"  *) exit 0 ;;\n" +
		"esac\n"
	if err := os.WriteFile(filepath.Join(binDir, "systemctl"), []byte(systemctlScript), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(binDir, "loginctl"), []byte("#!/bin/sh\necho yes\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(binDir, "ssh"), []byte("#!/bin/sh\necho ok\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

	ctx := context.Background()
	if _, err := Doctor(ctx, "cloud"); err == nil {
		t.Fatal("expected Doctor error before install")
	}
	if err := Service(ctx, root, "cloud", "install"); err != nil {
		t.Fatalf("Service cloud install failed: %v", err)
	}
	if info, err := Doctor(ctx, "cloud"); err != nil || info["linger"] != true {
		t.Fatalf("Doctor cloud failed: info=%v err=%v", info, err)
	}
	if err := Service(ctx, root, "cloud", "start"); err != nil {
		t.Fatalf("Service cloud start failed: %v", err)
	}
	host, _ := os.Hostname()
	now := time.Now().UnixMilli()
	st := Status{PID: os.Getpid(), Host: host, Running: true, State: "healthy", Mode: "polling", HeartbeatSeconds: 10, Progress: now, Updated: now}
	if err := AtomicJSON(filepath.Join(root, "var/status.json"), st); err != nil {
		t.Fatal(err)
	}
	release, err := Lock(root, "instance")
	if err != nil {
		t.Fatal(err)
	}
	if err := Health(ctx, root, "cloud"); err != nil {
		t.Fatalf("Health cloud failed: %v", err)
	}
	if _, err := Recovery(ctx, root, "cloud"); err == nil || !strings.Contains(err.Error(), "PID mismatch") {
		t.Fatalf("expected PID mismatch, got %v", err)
	}
	release()
	_ = os.Remove(filepath.Join(root, "var/status.json"))
	if err := Service(ctx, root, "cloud", "stop"); err != nil {
		t.Fatalf("Service cloud stop failed: %v", err)
	}
	if err := CLI(ctx, Options{Root: root, Side: "cloud", Args: []string{"service", "doctor"}}); err != nil {
		t.Fatalf("CLI service doctor cloud failed: %v", err)
	}
}
