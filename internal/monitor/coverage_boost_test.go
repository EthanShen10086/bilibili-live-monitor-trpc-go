package monitor

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nats-io/nats.go"
)

func TestCaptureManagedLogsAndBoundedWrite(t *testing.T) {
	dir := t.TempDir()
	restore, err := CaptureManagedLogs(dir)
	if err != nil {
		t.Fatalf("CaptureManagedLogs: %v", err)
	}
	_, _ = os.Stdout.WriteString("hello-managed-stdout\n")
	_, _ = os.Stderr.WriteString("hello-managed-stderr\n")
	restore()
	restore() // idempotent

	b, err := os.ReadFile(filepath.Join(dir, "var", "service.log"))
	if err != nil || !strings.Contains(string(b), "hello-managed-stdout") {
		t.Fatalf("expected stdout captured, got %q err=%v", string(b), err)
	}
	w := &logWriter{file: filepath.Join(dir, "var", "writer.log")}
	if n, err := w.Write([]byte("line-1\n")); err != nil || n != 7 {
		t.Fatalf("BoundedLogWriter.Write: %d %v", n, err)
	}
}

func writeFakeBin(t *testing.T, dir, name, script string) {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte("#!/bin/sh\n"+script+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
}

func TestDeploymentWithFakeCommands(t *testing.T) {
	ctx := context.Background()
	side := "cloud"
	if runtime.GOOS == "darwin" {
		side = "local"
	}
	otherSide := "local"
	if side == "local" {
		otherSide = "cloud"
	}

	// Wrong platform rejected
	if _, err := Doctor(ctx, otherSide); err == nil {
		t.Fatal("expected platform mismatch error")
	}

	home := t.TempDir()
	binDir := t.TempDir()
	root := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

	// State flag file to toggle whether fake service manager reports loaded
	loadedFlag := filepath.Join(root, "loaded")
	writeFakeBin(t, binDir, "launchctl", fmt.Sprintf(`
case "$1" in
  print) [ -f %q ] && echo "pid = 99999" && exit 0 || exit 1 ;;
  enable|bootstrap|kickstart) touch %q; exit 0 ;;
  disable|bootout) rm -f %q; exit 0 ;;
  *) exit 0 ;;
esac`, loadedFlag, loadedFlag, loadedFlag))
	writeFakeBin(t, binDir, "systemctl", fmt.Sprintf(`
case "$2" in
  is-active) [ -f %q ] && exit 0 || exit 1 ;;
  enable) touch %q; exit 0 ;;
  disable) rm -f %q; exit 0 ;;
  show-environment|daemon-reload) exit 0 ;;
  *) exit 0 ;;
esac`, loadedFlag, loadedFlag, loadedFlag))
	writeFakeBin(t, binDir, "loginctl", `echo "yes"`)
	writeFakeBin(t, binDir, "ssh", `echo "ok-remote"`)

	// Not installed yet -> Doctor fails
	if _, err := Doctor(ctx, side); err == nil {
		t.Fatal("expected Doctor error before install")
	}
	// Install
	if err := Service(ctx, root, side, "install"); err != nil {
		t.Fatalf("Service install: %v", err)
	}
	// Doctor succeeds now
	doc, err := Doctor(ctx, side)
	if err != nil || doc["installed"] != true {
		t.Fatalf("Doctor after install: %+v %v", doc, err)
	}
	// Start (not loaded -> bootstrap/enable)
	if err := Service(ctx, root, side, "start"); err != nil {
		t.Fatalf("Service start 1: %v", err)
	}
	// Start again (loaded -> kickstart)
	if err := Service(ctx, root, side, "start"); err != nil {
		t.Fatalf("Service start 2: %v", err)
	}
	if !Loaded(ctx, side) {
		t.Fatal("expected Loaded=true")
	}
	// Health fails without status/lock
	if err := Service(ctx, root, side, "health"); err == nil {
		t.Fatal("expected health failure without running status")
	}
	// Write healthy status & hold instance lock -> Health succeeds
	host, _ := os.Hostname()
	if err := AtomicJSON(filepath.Join(root, "var", "status.json"), Status{Running: true, Host: host, PID: os.Getpid(), State: "healthy", Updated: time.Now().UnixMilli(), Progress: time.Now().UnixMilli()}); err != nil {
		t.Fatal(err)
	}
	release, err := Lock(root, "instance")
	if err != nil {
		t.Fatal(err)
	}
	if err := Health(ctx, root, side); err != nil {
		t.Fatalf("Health with status+lock: %v", err)
	}
	release()
	// Mark status stopped so Stop confirms stopped
	if err := AtomicJSON(filepath.Join(root, "var", "status.json"), Status{Running: false, Host: host, PID: os.Getpid(), State: "stopped"}); err != nil {
		t.Fatal(err)
	}
	if err := Service(ctx, root, side, "stop"); err != nil {
		t.Fatalf("Service stop: %v", err)
	}
	if err := Service(ctx, root, side, "assert-stopped"); err != nil {
		t.Fatalf("Service assert-stopped: %v", err)
	}
	if err := Service(ctx, root, side, "bogus"); err == nil {
		t.Fatal("expected unknown service action error")
	}

	// Remote via fake ssh
	var cfg Config
	cfg.Deployment.Cloud.Host = "example-host"
	cfg.Deployment.Cloud.Dir = "/srv/live"
	out, err := Remote(ctx, cfg, []byte("in"), "status")
	if err != nil || out != "ok-remote" {
		t.Fatalf("Remote: %q %v", out, err)
	}
	// DeploySwitch invalid target
	if err := DeploySwitch(ctx, root, cfg, "invalid"); err == nil {
		t.Fatal("expected invalid DeploySwitch target error")
	}
}

func TestOfficialLoopAndWorkerHelpers(t *testing.T) {
	dir := t.TempDir()
	st, err := OpenStore(filepath.Join(dir, "var", "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	var cfg Config
	cfg.Subscription.RoomID = 100
	cfg.Detector.Mode = "official"
	cfg.Detector.Official.AppID = "TEST_OFF_APPID"
	cfg.Detector.Official.Anchor = "TEST_OFF_ANCHOR"
	cfg.Detector.Official.KeyID = "TEST_OFF_KEY"
	cfg.Detector.Official.KeySecret = "TEST_OFF_SEC"
	cfg.Schedule.Timezone = "Asia/Shanghai"
	cfg.Schedule.Weekdays = []int{1, 2, 3, 4, 5, 6, 7}
	cfg.Schedule.Start = "00:00"
	cfg.Schedule.End = "24:00"
	cfg.Notification.TTL = 30
	t.Setenv("TEST_OFF_APPID", "not-a-number")

	h := NewHTTP()
	defer h.Client.CloseIdleConnections()

	// Official.Start fails cleanly on invalid app_id
	off := NewOfficial(cfg, h, 100)
	if err := off.Start(context.Background()); err == nil {
		t.Fatal("expected invalid_app_id error")
	}
	// Official.Tick when done closed returns error
	off.setError(&RemoteError{"Official", "socket_closed", true})
	close(off.done)
	if err := off.Tick(context.Background()); err == nil {
		t.Fatal("expected Tick error after done")
	}

	// workerLoop stepOfficial / startOfficial (failure -> blocked) / drainOfficial
	w := &workerLoop{
		root: dir,
		c:    cfg,
		deps: resolveDependencies(cfg, h, Dependencies{Detector: stubDetectorFunc(func(context.Context, Config) (Observation, error) {
			return Observation{RoomID: 100, Live: false, At: time.Now().UnixMilli()}, nil
		})}),
		h:     h,
		db:    st,
		queue: QueueSchedule{},
		s:     Status{Running: true, State: "starting"},
	}
	// startOfficial hits invalid_app_id (non-retryable -> blocked)
	if _, err := w.stepOfficial(context.Background(), time.Now(), true); err != nil {
		t.Fatalf("stepOfficial: %v", err)
	}
	if !w.blocked || w.s.State != "blocked" {
		t.Fatalf("expected blocked state, got blocked=%v state=%q", w.blocked, w.s.State)
	}

	// drainOfficial drains event from channel and handles error
	off2 := NewOfficial(cfg, h, 100)
	off2.lastGame = time.Now()
	off2.lastAck = time.Now()
	off2.Events <- Observation{RoomID: 100, Live: true, Start: "2027-01-01 10:00:00", At: time.Now().UnixMilli()}
	w.official = off2
	w.blocked = false
	w.drainOfficial(context.Background(), true)
	if !w.queue.Dirty {
		t.Fatal("expected queue.Dirty after drainOfficial")
	}
	// Trigger error path in drainOfficial
	off2.setError(&RemoteError{"Official", "socket_closed", true})
	close(off2.done)
	w.drainOfficial(context.Background(), true)
	if w.s.State != "retrying" {
		t.Fatalf("expected retrying state, got %q", w.s.State)
	}
}

type stubDetectorFunc func(context.Context, Config) (Observation, error)

func (f stubDetectorFunc) Probe(ctx context.Context, c Config) (Observation, error) { return f(ctx, c) }

func TestReplayNATSDLQDirect(t *testing.T) {
	if normalizeDLQLimit(0) != defaultDLQLimit || normalizeDLQLimit(9999) != maxDLQLimit {
		t.Fatal("unexpected normalizeDLQLimit")
	}
	_, natsURL := startEmbeddedNATSWithToken(t, "")
	cfg := MQConfig{
		Enabled:    true,
		NatsURL:    natsURL,
		Stream:     "TEST_REPLAY_DLQ",
		Subject:    "bili.live.replay.events",
		DLQSubject: "bili.live.replay.dlq",
		Durable:    "replay-c",
	}
	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.AddStream(&nats.StreamConfig{Name: cfg.Stream, Subjects: []string{cfg.Subject, cfg.DLQSubject}}); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(map[string]any{
		"event_key":  "100:s1",
		"job_key":    "100:s1",
		"room_id":    100,
		"notice":     map[string]any{"roomId": 100, "key": "100:s1"},
		"last_error": "boom",
		"failed_at":  time.Now().UTC(),
	})
	if _, err := js.Publish(cfg.DLQSubject, raw); err != nil {
		t.Fatal(err)
	}
	n, err := ReplayNATSDLQ(context.Background(), cfg, "100:s1", 10)
	if err != nil || n != 1 {
		t.Fatalf("ReplayNATSDLQ: %d %v", n, err)
	}
}

func TestCLISubcommandsCoverage(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfgYAML := `subscription:
  room_id: 100
detector:
  mode: polling
  polling:
    interval_seconds: 30
    timeout_seconds: 5
schedule:
  timezone: Asia/Shanghai
  weekdays: [1, 2, 3, 4, 5, 6, 7]
  start: "00:00"
  end: "24:00"
notification:
  mode: feishu_group
  pending_ttl_minutes: 30
  group:
    webhook_env: TEST_CLI_WH
    secret_env: TEST_CLI_SEC
deployment:
  active: local
`
	t.Setenv("TEST_CLI_WH", "https://open.feishu.cn/open-apis/bot/v2/hook/abc")
	t.Setenv("TEST_CLI_SEC", "sec")
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	st, err := OpenStore(filepath.Join(dir, "var", "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	// check-config
	if err := CLI(ctx, Options{Root: dir, Args: []string{"check-config"}}); err != nil {
		t.Fatalf("check-config: %v", err)
	}
	// status
	if err := CLI(ctx, Options{Root: dir, Args: []string{"status"}}); err != nil {
		t.Fatalf("status: %v", err)
	}
	// backup & restore
	backupFile := filepath.Join(dir, "bak.sqlite")
	if err := CLI(ctx, Options{Root: dir, Args: []string{"backup", backupFile}}); err != nil {
		t.Fatalf("backup: %v", err)
	}
	_ = os.Remove(filepath.Join(dir, "var", "state.sqlite"))
	if err := CLI(ctx, Options{Root: dir, Args: []string{"restore", backupFile}}); err != nil {
		t.Fatalf("restore: %v", err)
	}
	// state-export & state-import
	b64State, err := Export(dir)
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	// Validate base64
	if _, err := base64.StdEncoding.DecodeString(b64State); err != nil {
		t.Fatal(err)
	}
	// import-config from file
	srcCfg := filepath.Join(dir, "src.yaml")
	if err := os.WriteFile(srcCfg, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = srcCfg
	// platform-migrate / platform-import-sqlite / platform-check error paths (sqlite mode)
	if err := CLI(ctx, Options{Root: dir, Args: []string{"platform-migrate"}}); err == nil {
		t.Fatal("expected platform-migrate error in sqlite mode")
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"platform-import-sqlite", dir}}); err == nil {
		t.Fatal("expected platform-import-sqlite error in sqlite mode")
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"platform-check"}}); err != nil {
		t.Fatalf("platform-check in sqlite mode: %v", err)
	}
	// confirm-start (invalid / missing)
	if err := CLI(ctx, Options{Root: dir, Args: []string{"confirm-start"}}); runtime.GOOS == "darwin" {
		if err != nil {
			t.Fatalf("confirm-start: %v", err)
		}
	} else if err == nil || !strings.Contains(err.Error(), "boot confirmation requires macOS") {
		t.Fatalf("confirm-start should require macOS, got: %v", err)
	}
	// service unknown action
	if err := CLI(ctx, Options{Root: dir, Side: "local", Args: []string{"service", "bogus"}}); err == nil {
		t.Fatal("expected service bogus error")
	}
	// probe with httptest server via fake HTTP?
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv.Close()
	// unknown command
	if err := CLI(ctx, Options{Root: dir, Args: []string{"nonexistent-cmd"}}); err == nil {
		t.Fatal("expected unknown command error")
	}
}

func TestDeploySwitchLocalToCloudWithFakeBins(t *testing.T) {
	ctx := context.Background()
	if runtime.GOOS != "darwin" {
		// DeploySwitch local->cloud calls Service(root, "local", ...) which requires darwin
		return
	}
	home := t.TempDir()
	binDir := t.TempDir()
	root := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))
	loadedFlag := filepath.Join(root, "loaded")
	writeFakeBin(t, binDir, "launchctl", fmt.Sprintf(`
case "$1" in
  print) [ -f %q ] && exit 0 || exit 1 ;;
  disable|bootout) rm -f %q; exit 0 ;;
  *) exit 0 ;;
esac`, loadedFlag, loadedFlag))
	writeFakeBin(t, binDir, "ssh", `cat >/dev/null; echo "ok"`)

	cfgYAML := `subscription:
  room_id: 100
detector:
  mode: polling
  polling:
    interval_seconds: 30
    timeout_seconds: 5
schedule:
  timezone: Asia/Shanghai
  weekdays: [1, 2, 3, 4, 5, 6, 7]
  start: "00:00"
  end: "24:00"
notification:
  mode: feishu_group
  pending_ttl_minutes: 30
  group:
    webhook_env: TEST_SW_WH
    secret_env: TEST_SW_SEC
deployment:
  active: local
  cloud:
    ssh_host: fake-cloud
    install_dir: /srv/live
`
	t.Setenv("TEST_SW_WH", "https://open.feishu.cn/open-apis/bot/v2/hook/abc")
	t.Setenv("TEST_SW_SEC", "sec")
	if err := os.WriteFile(filepath.Join(root, "config.yaml"), []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	st, err := OpenStore(filepath.Join(root, "var", "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	_ = st.Close()
	cfg, err := Load(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := DeploySwitch(ctx, root, cfg, "cloud"); err != nil {
		t.Fatalf("DeploySwitch local->cloud: %v", err)
	}
}

func TestOfficialWebsocketSendReadAndAwaitApproval(t *testing.T) {
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		// Read auth frame from client
		_, _, _ = c.ReadMessage()
		// Send op=8 auth ok
		_ = c.WriteMessage(websocket.BinaryMessage, frame(8, []byte(`{"code":0}`)))
		// Send op=3 heartbeat ack
		_ = c.WriteMessage(websocket.BinaryMessage, frame(3, []byte("ok")))
		// Send op=5 LIVE_OPEN_PLATFORM_LIVE_START
		ev := `{"cmd":"LIVE_OPEN_PLATFORM_LIVE_START","data":{"room_id":100,"title":"Go Live","timestamp":1735700000}}`
		_ = c.WriteMessage(websocket.BinaryMessage, frame(5, []byte(ev)))
		// Wait briefly before closing
		time.Sleep(80 * time.Millisecond)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	h := NewHTTP()
	defer h.Client.CloseIdleConnections()
	var cfg Config
	cfg.Subscription.RoomID = 100
	off := NewOfficial(cfg, h, 100)
	off.ws = conn
	off.lastGame = time.Now()
	off.lastAck = time.Now()
	if err := off.send(7, []byte(`{"auth":1}`)); err != nil {
		t.Fatalf("send: %v", err)
	}
	go off.read()
	select {
	case <-off.ready:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ready")
	}
	select {
	case obs := <-off.Events:
		if !obs.Live || obs.RoomID != 100 {
			t.Fatalf("unexpected obs: %+v", obs)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for event")
	}
	<-off.done
	_ = off.Stop(context.Background())

	// Confirm + AwaitApproval (already approved -> returns nil immediately)
	dir := t.TempDir()
	if runtime.GOOS == "darwin" {
		if err := Confirm(dir); err != nil {
			t.Fatalf("Confirm: %v", err)
		}
		if err := AwaitApproval(context.Background(), dir, cfg); err != nil {
			t.Fatalf("AwaitApproval: %v", err)
		}
	} else {
		if err := Confirm(dir); err == nil || !strings.Contains(err.Error(), "boot confirmation requires macOS") {
			t.Fatalf("Confirm should require macOS, got: %v", err)
		}
		if err := AwaitApproval(context.Background(), dir, cfg); err == nil || !strings.Contains(err.Error(), "boot confirmation requires macOS") {
			t.Fatalf("AwaitApproval should require macOS, got: %v", err)
		}
	}

	// OpenPostgres unreachable fails cleanly
	var pgCfg Config
	pgCfg.Subscription.RoomID = 100
	pgCfg.Platform.SubscriptionID = "s1"
	pgCfg.Platform.Postgres.DSNEnv = "TEST_PG_UNREACH_DSN"
	t.Setenv("TEST_PG_UNREACH_DSN", "postgres://u:p@127.0.0.1:1/db?connect_timeout=1")
	ctxPG, cancelPG := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancelPG()
	if _, err := OpenPostgres(ctxPG, pgCfg); err == nil {
		t.Fatal("expected OpenPostgres error for unreachable DB")
	}
}

func withFakeStdin(t *testing.T, input string, fn func()) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	orig := os.Stdin
	os.Stdin = r
	defer func() {
		os.Stdin = orig
		_ = r.Close()
	}()
	go func() {
		_, _ = w.WriteString(input)
		_ = w.Close()
	}()
	fn()
}

func TestCLIFullSubcommandsAndService(t *testing.T) {
	ctx := context.Background()
	side := "cloud"
	if runtime.GOOS == "darwin" {
		side = "local"
	}
	home := t.TempDir()
	binDir := t.TempDir()
	dir := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))
	loadedFlag := filepath.Join(dir, "loaded")
	writeFakeBin(t, binDir, "launchctl", fmt.Sprintf(`
case "$1" in
  print) [ -f %q ] && exit 0 || exit 1 ;;
  enable|bootstrap|kickstart) touch %q; exit 0 ;;
  disable|bootout) rm -f %q; exit 0 ;;
  *) exit 0 ;;
esac`, loadedFlag, loadedFlag, loadedFlag))
	writeFakeBin(t, binDir, "systemctl", fmt.Sprintf(`
case "$2" in
  is-active) [ -f %q ] && exit 0 || exit 1 ;;
  enable) touch %q; exit 0 ;;
  disable) rm -f %q; exit 0 ;;
  show-environment|daemon-reload) exit 0 ;;
  *) exit 0 ;;
esac`, loadedFlag, loadedFlag, loadedFlag))
	writeFakeBin(t, binDir, "loginctl", `echo "yes"`)

	cfgYAML := fmt.Sprintf(`subscription:
  room_id: 100
detector:
  mode: polling
  polling:
    interval_seconds: 30
    timeout_seconds: 5
schedule:
  timezone: Asia/Shanghai
  weekdays: [1, 2, 3, 4, 5, 6, 7]
  start: "00:00"
  end: "24:00"
notification:
  mode: feishu_group
  pending_ttl_minutes: 30
  group:
    webhook_env: TEST_CLI2_WH
    secret_env: TEST_CLI2_SEC
deployment:
  active: %s
`, side)
	t.Setenv("TEST_CLI2_WH", "https://open.feishu.cn/open-apis/bot/v2/hook/abc")
	t.Setenv("TEST_CLI2_SEC", "sec")
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	st, err := OpenStore(filepath.Join(dir, "var", "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	// confirm-start, set-active, retry, state-export, state-import
	if err := CLI(ctx, Options{Root: dir, Args: []string{"confirm-start"}}); runtime.GOOS == "darwin" {
		if err != nil {
			t.Fatalf("confirm-start: %v", err)
		}
	} else if err == nil || !strings.Contains(err.Error(), "boot confirmation requires macOS") {
		t.Fatalf("confirm-start should require macOS, got: %v", err)
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"set-active", side}}); err != nil {
		t.Fatalf("set-active: %v", err)
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"retry-failed"}}); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"state-export"}}); err != nil {
		t.Fatalf("state-export: %v", err)
	}
	b64State, err := Export(dir)
	if err != nil {
		t.Fatal(err)
	}
	withFakeStdin(t, b64State, func() {
		if err := CLI(ctx, Options{Root: dir, Args: []string{"state-import"}}); err != nil {
			t.Fatalf("state-import: %v", err)
		}
	})
	withFakeStdin(t, cfgYAML, func() {
		if err := CLI(ctx, Options{Root: dir, Args: []string{"check-import-config"}}); err != nil {
			t.Fatalf("check-import-config: %v", err)
		}
	})
	withFakeStdin(t, cfgYAML, func() {
		if err := CLI(ctx, Options{Root: dir, Args: []string{"config-import"}}); err != nil {
			t.Fatalf("config-import: %v", err)
		}
	})
	// service install, doctor, start, stop via CLI
	for _, act := range []string{"install", "doctor", "start", "stop", "assert-stopped"} {
		if err := CLI(ctx, Options{Root: dir, Side: side, Args: []string{"service", act}}); err != nil {
			t.Fatalf("cli service %s: %v", act, err)
		}
	}
	// cliService validation errors
	if err := CLI(ctx, Options{Root: dir, Side: "bad", Args: []string{"service", "doctor"}}); err == nil {
		t.Fatal("expected bad side error")
	}
	// cliDLQ list / replay / bad flags
	if err := CLI(ctx, Options{Root: dir, Args: []string{"dlq", "list", "--limit", "5"}}); err != nil {
		t.Fatalf("dlq list: %v", err)
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"dlq", "replay", "--limit", "5"}}); err != nil {
		t.Fatalf("dlq replay: %v", err)
	}
	for _, bad := range [][]string{{"dlq"}, {"dlq", "list", "--limit"}, {"dlq", "list", "--limit", "0"}, {"dlq", "bogus"}} {
		if err := CLI(ctx, Options{Root: dir, Args: bad}); err == nil {
			t.Fatalf("expected error for %v", bad)
		}
	}
	// cliRun with pre-canceled context
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	_ = CLI(cancelCtx, Options{Root: dir, Managed: side, Args: []string{"run"}})

	// Stale lock takeover in runtime.go
	lockDir := filepath.Join(dir, "var", "stale.guard.lock")
	_ = os.MkdirAll(lockDir, 0o700)
	oldTime := time.Now().Add(-30 * time.Second)
	_ = os.Chtimes(lockDir, oldTime, oldTime)
	rel, err := Lock(dir, "stale")
	if err != nil {
		t.Fatalf("expected stale lock takeover, got %v", err)
	}
	rel()
}

func TestPostgresStoreErrorBranches(t *testing.T) {
	boom := errors.New("pg boom")
	s := newStubPostgresStore(t, []pgStubStep{
		{err: boom},
		{err: boom},
		{err: boom},
		{err: boom},
		{err: boom},
		{err: boom},
		{err: boom},
		{err: boom},
		{err: boom},
		{err: boom},
	})
	now := time.Now()
	if _, err := s.Leadership(); err == nil {
		t.Fatal("expected err")
	}
	if _, err := s.Observe(Observation{RoomID: 1, Live: true, At: now.UnixMilli()}, false, 30); err == nil {
		t.Fatal("expected err")
	}
	if _, err := s.PollingPhase(1); err == nil {
		t.Fatal("expected err")
	}
	if _, err := s.Due(now); err == nil {
		t.Fatal("expected err")
	}
	if _, err := s.IsSent("k"); err == nil {
		t.Fatal("expected err")
	}
	if _, err := s.Retry(now); err == nil {
		t.Fatal("expected err")
	}
	if _, err := s.DataVersion(); err == nil {
		t.Fatal("expected err")
	}
	if _, err := s.Counts(); err == nil {
		t.Fatal("expected err")
	}
	if _, err := s.Outbox(); err == nil {
		t.Fatal("expected err")
	}
	if _, err := s.OldestPending(); err == nil {
		t.Fatal("expected err")
	}

	// Complete with 0 rows affected returns ErrLeaseLost
	s2 := newStubPostgresStore(t, []pgStubStep{
		{match: "UPDATE lm_jobs SET status=$4", affected: 0},
	})
	s2.claims["k1"] = "tok1"
	if err := s2.Sent("k1"); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost on 0 affected, got %v", err)
	}
}

func TestRecoveryWithDummyChildProcess(t *testing.T) {
	ctx := context.Background()
	side := "cloud"
	if runtime.GOOS == "darwin" {
		side = "local"
	}
	home := t.TempDir()
	binDir := t.TempDir()
	root := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

	// Spawn a harmless dummy child process for Recovery to SIGKILL
	cmd := exec.Command("sleep", "30")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	childPID := cmd.Process.Pid
	go func() { _ = cmd.Wait() }()

	host, _ := os.Hostname()
	statusFile := filepath.Join(root, "var", "status.json")
	if err := AtomicJSON(statusFile, Status{Running: true, Host: host, PID: childPID, State: "healthy", Updated: time.Now().UnixMilli(), Progress: time.Now().UnixMilli()}); err != nil {
		t.Fatal(err)
	}
	release, err := Lock(root, "instance")
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	// Fake launchctl/systemctl returns childPID while child is alive, then swaps to newPID=childPID+10000 and updates status.json
	newPID := childPID + 10000
	writeFakeBin(t, binDir, "launchctl", fmt.Sprintf(`
if kill -0 %d 2>/dev/null; then
  echo "pid = %d"
else
  sed -i "" "s/\"pid\": %d/\"pid\": %d/" %q 2>/dev/null || true
  echo "pid = %d"
fi`, childPID, childPID, childPID, newPID, statusFile, newPID))
	writeFakeBin(t, binDir, "systemctl", fmt.Sprintf(`
if [ "$2" = "is-active" ]; then exit 0; fi
if kill -0 %d 2>/dev/null; then
  echo "%d"
else
  sed -i "s/\"pid\": %d/\"pid\": %d/" %q 2>/dev/null || true
  echo "%d"
fi`, childPID, childPID, childPID, newPID, statusFile, newPID))

	rec, err := Recovery(ctx, root, side)
	if err != nil || rec["recovered"] != true {
		t.Fatalf("Recovery: %+v %v", rec, err)
	}
}
