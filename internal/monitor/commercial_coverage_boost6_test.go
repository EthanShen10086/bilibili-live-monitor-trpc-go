package monitor

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type stubMetricsObserver struct {
	noopObserver
	biliAPICalls int
	riskCalls    int
	feishuCalls  int
	mqConn       bool
	mqMsgs       int
}

func (s *stubMetricsObserver) RecordPollDuration(time.Duration)            {}
func (s *stubMetricsObserver) RecordPublishToPush(string, time.Duration)   {}
func (s *stubMetricsObserver) RecordBiliAPI(string, string, time.Duration) { s.biliAPICalls++ }
func (s *stubMetricsObserver) RecordBiliRisk(string, string)               { s.riskCalls++ }
func (s *stubMetricsObserver) SetBiliRiskBackoff(time.Duration)            {}
func (s *stubMetricsObserver) RecordFeishuRequest(string, time.Duration)   { s.feishuCalls++ }
func (s *stubMetricsObserver) RecordNotification(string)                   {}
func (s *stubMetricsObserver) RecordRPCDispatch(string, string)            {}
func (s *stubMetricsObserver) RecordPollOutcome(string)                    {}
func (s *stubMetricsObserver) SetBlindSpotSeconds(time.Duration)           {}
func (s *stubMetricsObserver) SetMQConnected(v bool)                       { s.mqConn = v }
func (s *stubMetricsObserver) RecordMQMessage(string, string)              { s.mqMsgs++ }

func TestRedactLoggerAndMetricsHooksAndHealthcheckCLI(t *testing.T) {
	// 1. Redact logger WithAttrs, WithGroup, Group attr, Any(string), Any(error), Any(struct), sensitive key
	var buf bytes.Buffer
	logger := NewLogger(&buf).With("token", "secret-abc", "err", errors.New("SESSDATA=xyz")).WithGroup("grp")
	logger.Info("webhook https://open.feishu.cn/open-apis/bot/v2/hook/secret123",
		slog.Group("nested",
			slog.String("msg", "bearer tok123456"),
			slog.Any("any_str", "cookie=SESSDATA=abc"),
			slog.Any("any_err", errors.New("app_secret=boom")),
			slog.Any("any_map", map[string]any{"password": "p1", "ok": "v"}),
			slog.Int("num", 42),
		),
	)
	out := buf.String()
	if strings.Contains(out, "secret-abc") || strings.Contains(out, "secret123") || strings.Contains(out, "tok123456") {
		t.Fatalf("redacted logger leaked secret: %s", out)
	}
	if SafeLogReason(nil) != "" {
		t.Fatal("SafeLogReason(nil) should be empty")
	}

	// 2. Metrics hooks & classifiers
	obs := &stubMetricsObserver{}
	recordBiliAPI(obs, "room_info", "ok", -5*time.Second)
	recordBiliRisk(obs, "room_info", "-352")
	recordFeishuRequest(obs, "ok", time.Second)
	setBiliRiskBackoff(obs, -time.Second)
	recordPollDuration(obs, -time.Second)
	recordPublishToPush(obs, "live_start", -time.Second)
	setMQConnected(obs, true)
	recordMQMessage(obs, "publish", "ok")
	if obs.biliAPICalls != 1 || obs.riskCalls != 1 || obs.feishuCalls != 1 || !obs.mqConn || obs.mqMsgs != 1 {
		t.Fatalf("unexpected metrics observer counts: %+v", obs)
	}
	for _, err := range []error{
		nil,
		&RemoteError{"Bilibili", "-352", true},
		&RemoteError{"HTTP", "network_or_timeout", true},
		&RemoteError{"Bilibili", "schema_changed", false},
		&RemoteError{"HTTP", "502", true},
		&RemoteError{"Bilibili", "1000", false},
		errors.New("generic"),
	} {
		_, _ = classifyBiliOutcome(err)
		_ = classifyPollOutcome(err)
	}
	for _, err := range []error{
		nil,
		&RemoteError{"HTTP", "network_or_timeout", true},
		&RemoteError{"HTTP", "503", true},
		&RemoteError{"HTTP", "400", false},
		&RemoteError{"Feishu", "19021", false},
		errors.New("generic"),
	} {
		_ = classifyFeishuOutcome(err)
	}

	// 3. cliHealthcheck live / ready / business with healthy & missing status
	root := t.TempDir()
	_ = os.MkdirAll(filepath.Join(root, "var"), 0o700)
	if err := cliHealthcheck(root, "live"); err == nil {
		t.Fatal("expected live healthcheck error when status.json missing")
	}
	host, _ := os.Hostname()
	now := time.Now().UnixMilli()
	st := Status{PID: os.Getpid(), Host: host, Running: true, State: "healthy", Mode: "polling", HeartbeatSeconds: 10, Progress: now, Updated: now}
	if err := AtomicJSON(filepath.Join(root, "var/status.json"), st); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"live", "ready", "business"} {
		if err := cliHealthcheck(root, kind); err != nil {
			t.Fatalf("cliHealthcheck(%s) failed: %v", kind, err)
		}
	}
	if err := cliHealthcheck(root, "invalid"); err == nil {
		t.Fatal("expected error for invalid healthcheck kind")
	}

	// 4. Switch rollback failure branches
	errBoom := errors.New("boom")
	noop := func(string) error { return nil }
	noopT := func(string, string) error { return nil }
	if err := Switch("local", "local", SwitchOps{Health: noop}); err != nil {
		t.Fatalf("Switch same side failed: %v", err)
	}
	if err := Switch("local", "cloud", SwitchOps{Preflight: func(string) error { return errBoom }}); err == nil {
		t.Fatal("expected preflight error")
	}
	if err := Switch("local", "cloud", SwitchOps{
		Preflight: noop, Stop: noop, Assert: noop, Transfer: noopT, Active: noop,
		Start: func(s string) error {
			if s == "cloud" {
				return errBoom
			}
			return nil
		},
		Health: noop,
	}); err == nil || !strings.Contains(err.Error(), "source restored") {
		t.Fatalf("expected source restored error, got %v", err)
	}
	if err := Switch("local", "cloud", SwitchOps{
		Preflight: noop,
		Stop: func(s string) error {
			if s == "cloud" {
				return errBoom
			}
			return nil
		},
		Assert: noop,
	}); err == nil {
		t.Fatal("expected target stop error")
	}
	if err := Switch("local", "cloud", SwitchOps{
		Preflight: noop, Stop: noop, Assert: noop,
		Transfer: func(from, to string) error {
			if from == "cloud" {
				return errBoom
			}
			return nil
		},
		Active: noop,
		Start:  func(string) error { return errBoom },
		Health: noop,
	}); err == nil || !strings.Contains(err.Error(), "return-state transfer failed") {
		t.Fatalf("expected return-state transfer failed, got %v", err)
	}

	// 5. ListDLQ / ReplayDLQ with unreachable NATS URL & limit <= 0 default
	c := testConfig(t)
	c.MQ = MQConfig{
		Enabled:    true,
		NatsURL:    "nats://127.0.0.1:1",
		Stream:     "BILI_TEST_UNREACH",
		Subject:    "bili.test.u.ev",
		DLQSubject: "bili.test.u.dlq",
		Durable:    "u-dur",
		MaxDeliver: 2,
	}
	listed, err := ListDLQ(context.Background(), root, c, 0)
	if err != nil || listed.NATSError == "" {
		t.Fatalf("expected soft NATSError on unreachable NATS, got %+v err=%v", listed, err)
	}
	replayed, err := ReplayDLQ(context.Background(), root, c, "", 0)
	if err != nil || replayed.NATSError == "" {
		t.Fatalf("expected soft NATSError on replay unreachable NATS, got %+v err=%v", replayed, err)
	}

	// 6. cliImportConfig via stdin pipe (valid & invalid YAML)
	origStdin := os.Stdin
	t.Cleanup(func() { os.Stdin = origStdin })
	rPipe, wPipe, _ := os.Pipe()
	_, _ = wPipe.Write([]byte(":::invalid"))
	_ = wPipe.Close()
	os.Stdin = rPipe
	if err := cliImportConfig(context.Background(), Options{Root: root}, NewHTTP(), "check-import-config"); err == nil {
		t.Fatal("expected invalid incoming YAML error")
	}
	_ = rPipe.Close()

	t.Setenv("TEST_IMP_WH", "https://open.feishu.cn/open-apis/bot/v2/hook/imp")
	t.Setenv("TEST_IMP_SEC", "sec")
	validYAML := "subscription:\n  room_id: 1616\ndetector:\n  mode: polling\n  polling:\n    interval_minutes: 1\n    notified_live_interval_minutes: 5\n    timeout_seconds: 5\nschedule:\n  timezone: Asia/Shanghai\n  weekdays: [1, 2, 3, 4, 5, 6, 7]\n  start: '00:00'\n  end: '24:00'\nnotification:\n  mode: feishu_group\n  pending_ttl_minutes: 30\n  group:\n    webhook_env: TEST_IMP_WH\n    secret_env: TEST_IMP_SEC\ndeployment:\n  active: local\nplatform:\n  storage: sqlite\n  cache: memory\n  queue: database\n  role: both\n"
	rPipe2, wPipe2, _ := os.Pipe()
	_, _ = wPipe2.Write([]byte(validYAML))
	_ = wPipe2.Close()
	os.Stdin = rPipe2
	if err := cliImportConfig(context.Background(), Options{Root: root}, NewHTTP(), "check-import-config"); err != nil {
		t.Fatalf("cliImportConfig valid YAML failed: %v", err)
	}
	_ = rPipe2.Close()

	// 7. CaptureManagedLogs happy path & restore
	capRoot := t.TempDir()
	restore, err := CaptureManagedLogs(capRoot)
	if err != nil {
		t.Fatalf("CaptureManagedLogs failed: %v", err)
	}
	restore()

	// 8. Feishu.Send plain-text & card error branches via httptest
	feishuSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("{\"code\":0}"))
	}))
	defer feishuSrv.Close()
	cF := testConfig(t)
	cF.Notification.Format = "text"
	f := &Feishu{
		Config: cF,
		HTTP:   NewHTTP(),
		Lookup: func(k string) string {
			if k == cF.Notification.Group.Webhook {
				return feishuSrv.URL
			}
			return "sec"
		},
	}
	if err := f.Send(context.Background(), "hello", "k1"); err != nil {
		t.Fatalf("Feishu.Send failed: %v", err)
	}
	if err := f.SendNotice(context.Background(), NoticeView{}, "hello", "k1"); err != nil {
		t.Fatalf("Feishu.SendNotice text failed: %v", err)
	}
}

func TestCoverageTopUpStoreAndSwitch(t *testing.T) {
	errBoom := errors.New("boom")
	noop := func(string) error { return nil }
	noopT := func(string, string) error { return nil }
	// Switch: target stop unconfirmed & source recovery failed
	if err := Switch("local", "cloud", SwitchOps{
		Preflight: noop, Stop: func(s string) error {
			if s == "cloud" {
				return errBoom
			}
			return nil
		}, Assert: noop,
	}); err == nil {
		t.Fatal("expected error")
	}
	if err := Switch("local", "cloud", SwitchOps{
		Preflight: noop, Stop: noop, Assert: noop, Transfer: noopT, Active: noop,
		Start:  func(string) error { return errBoom },
		Health: noop,
	}); err == nil || !strings.Contains(err.Error(), "source recovery failed") {
		t.Fatalf("expected source recovery failed, got %v", err)
	}
	// Switch: transfer failure before start
	if err := Switch("local", "cloud", SwitchOps{
		Preflight: noop, Stop: noop, Assert: noop,
		Transfer: func(string, string) error { return errBoom },
		Active:   noop, Start: noop, Health: noop,
	}); err == nil || !strings.Contains(err.Error(), "source restored") {
		t.Fatalf("expected source restored, got %v", err)
	}
	// Store PollingPhase & ActiveLiveSession & Counts & OldestPending on fresh DB
	root := t.TempDir()
	_ = os.MkdirAll(filepath.Join(root, "var"), 0o700)
	db, err := OpenStore(filepath.Join(root, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if ph, err := db.PollingPhase(1616); err != nil || ph == "" {
		t.Fatalf("PollingPhase failed: %q %v", ph, err)
	}
	if _, err := db.ActiveLiveSession(); err != nil {
		t.Fatalf("ActiveLiveSession failed: %v", err)
	}
	if _, err := db.Counts(); err != nil {
		t.Fatalf("Counts failed: %v", err)
	}
	if _, err := db.OldestPending(); err != nil {
		t.Fatalf("OldestPending failed: %v", err)
	}
	if _, err := db.NextWake(); err != nil {
		t.Fatalf("NextWake failed: %v", err)
	}
	if _, err := db.DataVersion(); err != nil {
		t.Fatalf("DataVersion failed: %v", err)
	}
	// Redis cache invalid URL & Put/Get error branches
	if _, err := OpenRedisCache("://bad-url", "pfx:"); err == nil {
		t.Fatal("expected bad redis url error")
	}
	if c, err := OpenRedisCache("redis://127.0.0.1:1/0", "pfx:"); err == nil {
		c.Put(context.Background(), "k", []byte("v"), time.Second)
		_, _ = c.Get(context.Background(), "k")
		_ = c.Close()
	}
}

func TestBackupRestoreAndImportSQLiteEdgeErrors(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	_ = os.MkdirAll(filepath.Join(root, "var"), 0o700)

	// BackupSQLite relative path rejected
	if err := BackupSQLite(ctx, root, "relative.sqlite"); err == nil {
		t.Fatal("expected relative backup path error")
	}
	// RestoreSQLite relative path rejected
	if err := RestoreSQLite(ctx, root, "relative.sqlite"); err == nil {
		t.Fatal("expected relative restore path error")
	}
	// RestoreSQLite missing file rejected
	if err := RestoreSQLite(ctx, root, filepath.Join(t.TempDir(), "missing.sqlite")); err == nil {
		t.Fatal("expected missing restore file error")
	}
	// RestoreSQLite non-sqlite file rejected
	badFile := filepath.Join(t.TempDir(), "not.sqlite")
	_ = os.WriteFile(badFile, []byte("not a sqlite database"), 0o600)
	if err := RestoreSQLite(ctx, root, badFile); err == nil {
		t.Fatal("expected invalid sqlite file error")
	}
	// BackupSQLite when destination already exists rejected
	db, err := OpenStore(filepath.Join(root, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	existing := filepath.Join(t.TempDir(), "exists.sqlite")
	_ = os.WriteFile(existing, []byte("x"), 0o600)
	if err := BackupSQLite(ctx, root, existing); err == nil {
		t.Fatal("expected existing destination error")
	}

	// RestoreSQLite into non-empty target rejected
	validBak := filepath.Join(t.TempDir(), "valid.sqlite")
	if err := BackupSQLite(ctx, root, validBak); err != nil {
		t.Fatalf("BackupSQLite failed: %v", err)
	}
	if err := RestoreSQLite(ctx, root, validBak); err == nil {
		t.Fatal("expected non-empty target restore error")
	}

	// cliTestNotification with stub HTTP client & valid Feishu URL
	c := testConfig(t)
	t.Setenv(c.Notification.Group.Webhook, "https://open.feishu.cn/open-apis/bot/v2/hook/unit")
	t.Setenv(c.Notification.Group.Secret, "sec")
	h := &HTTP{Client: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: 200,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader("{\"code\":0}")),
		}, nil
	})}}
	if err := cliTestNotification(ctx, c, h); err != nil {
		t.Fatalf("cliTestNotification failed: %v", err)
	}

	// Status.BusinessHealthy / Live / Ready edge branches
	now := time.Now()
	var dead Status
	if dead.Live(now) || dead.Ready(now) || dead.BusinessHealthy(now) {
		t.Fatal("zero Status should not be live/ready/healthy")
	}
	blocked := Status{Running: true, State: "blocked", HeartbeatSeconds: 10, Progress: now.UnixMilli(), Updated: now.UnixMilli()}
	if blocked.BusinessHealthy(now) {
		t.Fatal("blocked status should not be BusinessHealthy")
	}
	degraded := Status{Running: true, State: "retrying", HeartbeatSeconds: 10, Progress: now.UnixMilli(), Updated: now.UnixMilli(), OldestPending: now.Add(-time.Hour).UnixMilli()}
	_ = degraded.BusinessHealthy(now)
	_ = degraded.Ready(now)
}
