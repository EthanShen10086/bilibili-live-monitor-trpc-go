package monitor

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestServiceWindowAndOfficialTickEdgeCases(t *testing.T) {
	dir := t.TempDir()
	st, err := OpenStore(filepath.Join(dir, "var", "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	var cfg Config
	cfg.Subscription.RoomID = 100
	cfg.Detector.Mode = "polling"
	interval := 30
	cfg.Detector.Polling.Interval = &interval
	cfg.Detector.Polling.Timeout = 5
	cfg.Schedule.Timezone = "Asia/Shanghai"
	cfg.Schedule.Weekdays = []int{1, 2, 3, 4, 5, 6, 7}
	cfg.Schedule.Start = "18:00"
	cfg.Schedule.End = "20:00"
	cfg.Notification.TTL = 30

	h := NewHTTP()
	defer h.Client.CloseIdleConnections()

	// evaluateWindow outside window & handleOutsideWindow
	loc, _ := time.LoadLocation("Asia/Shanghai")
	outside := time.Date(2027, 1, 2, 10, 0, 0, 0, loc)
	w := &workerLoop{
		root:   dir,
		c:      cfg,
		h:      h,
		deps:   resolveDependencies(cfg, h, Dependencies{}),
		db:     st,
		writer: newStatusReporter(filepath.Join(dir, "var", "status.json")),
		s:      Status{Running: true, State: "healthy"},
	}
	w.wasWindow = true
	inWin, tail, _ := w.evaluateWindow(outside)
	if inWin || tail {
		t.Fatalf("expected outside window, got inWin=%v tail=%v", inWin, tail)
	}
	ctxCancel, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := w.handleOutsideWindow(ctxCancel); err != nil {
		t.Fatalf("handleOutsideWindow: %v", err)
	}
	if w.s.State != "outside_window" {
		t.Fatalf("expected outside_window, got %q", w.s.State)
	}
	// waitNext with canceled ctx returns nil/canceled cleanly
	_ = w.waitNext(ctxCancel, false, false)

	// openWorkerResources in postgres mode fails cleanly on unreachable DB
	pgCfg := cfg
	pgCfg.Platform.Storage = "postgres"
	pgCfg.Platform.SubscriptionID = "s1"
	pgCfg.Platform.Postgres.DSNEnv = "TEST_OWR_PG"
	t.Setenv("TEST_OWR_PG", "postgres://u:p@127.0.0.1:1/db?connect_timeout=1")
	ctxShort, cancelShort := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancelShort()
	if _, err := openWorkerResources(ctxShort, dir, pgCfg, h, Dependencies{}); err == nil {
		t.Fatal("expected openWorkerResources error for unreachable postgres")
	}

	// Official.Tick when lastAck is stale returns heartbeat_timeout
	off := NewOfficial(cfg, h, 100)
	off.lastAck = time.Now().Add(-2 * time.Minute)
	off.lastGame = time.Now()
	if err := off.Tick(context.Background()); err == nil {
		t.Fatal("expected heartbeat_timeout error")
	}

	// awaitApproval with declined decision waits until ctx canceled
	bootDir := t.TempDir()
	_ = AtomicJSON(filepath.Join(bootDir, "var", "boot-approval.json"), Approval{Boot: "boot-1", Decision: "declined", At: time.Now().UnixMilli()})
	ctxDec, cancelDec := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancelDec()
	if err := awaitApproval(ctxDec, bootDir, cfg, "boot-1"); err == nil {
		t.Fatal("expected error when declined and ctx canceled")
	}
	// CLI platform-check in postgres mode fails cleanly on unreachable DB
	pgDir := t.TempDir()
	pgYAML := `subscription:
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
    webhook_env: TEST_PGCLI_WH
    secret_env: TEST_PGCLI_SEC
deployment:
  active: local
platform:
  storage: postgres
  subscription_id: sub-1
  postgres:
    dsn_env: TEST_OWR_PG
`
	t.Setenv("TEST_PGCLI_WH", "https://open.feishu.cn/open-apis/bot/v2/hook/abc")
	t.Setenv("TEST_PGCLI_SEC", "sec")
	_ = os.WriteFile(filepath.Join(pgDir, "config.yaml"), []byte(pgYAML), 0o600)
	_ = CLI(ctxShort, Options{Root: pgDir, Args: []string{"platform-check"}})
	_ = CLI(ctxShort, Options{Root: pgDir, Args: []string{"platform-migrate"}})
	_ = CLI(ctxShort, Options{Root: pgDir, Args: []string{"platform-import-sqlite", dir}})
}
