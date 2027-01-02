package eventplatform

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/secrets"
	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/store"
	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/monitor"
	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/observability"
)

func TestImportHappyPathAndPrivateMode(t *testing.T) {
	origStore := openPlatformStore
	t.Cleanup(func() { openPlatformStore = origStore })

	s1, _ := os.ReadFile("store/schema.sql")
	s2, _ := os.ReadFile("store/schema_v2.sql")
	h1 := fmt.Sprintf("%x", sha256.Sum256(s1))
	h2 := fmt.Sprintf("%x", sha256.Sum256(s2))

	root := t.TempDir()
	t.Setenv("FEISHU_APP_ID", "cli_app")
	t.Setenv("FEISHU_APP_SECRET", "cli_sec")
	t.Setenv("FEISHU_RECEIVE_ID", "ou_123")
	cfgYAML := "subscription:\n  room_id: 1616\ndetector:\n  mode: polling\n  polling:\n    interval_minutes: 1\n    notified_live_interval_minutes: 5\n    timeout_seconds: 5\nschedule:\n  timezone: Asia/Shanghai\n  weekdays: [1, 2, 3, 4, 5, 6, 7]\n  start: '00:00'\n  end: '24:00'\nnotification:\n  mode: feishu_private\n  pending_ttl_minutes: 30\n  private:\n    app_id_env: FEISHU_APP_ID\n    app_secret_env: FEISHU_APP_SECRET\n    receive_id_type: open_id\n    receive_id_env: FEISHU_RECEIVE_ID\ndeployment:\n  active: local\nplatform:\n  storage: sqlite\n  cache: memory\n  queue: database\n  role: both\n"
	if err := os.WriteFile(filepath.Join(root, "config.yaml"), []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	snap := filepath.Join(root, "legacy.sqlite")
	db, err := sql.Open("sqlite", snap)
	if err != nil {
		t.Fatal(err)
	}
	jobPayload, _ := json.Marshal(monitor.Notice{Key: "1616:start:1", Observation: monitor.Observation{RoomID: 1616, Live: true, Title: "t"}})
	_, err = db.Exec("CREATE TABLE observations (room INTEGER, live INTEGER, start TEXT, key TEXT); CREATE TABLE jobs (payload TEXT, status TEXT, attempts INTEGER, next INTEGER, expires INTEGER); INSERT INTO observations VALUES (1616, 1, '2026-01-01T00:00:00Z', '1616:start:1'); INSERT INTO jobs VALUES (?, 'pending', 0, 1000, 2000);", string(jobPayload))
	if err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	openPlatformStore = func(context.Context, string, *secrets.Vault) (*store.DB, error) {
		return newEPDB(t, []epStep{
			{match: "SELECT count(*) FROM ep_migrations", rows: [][]driver.Value{{int64(2)}}},
			{match: "SELECT checksum FROM ep_migrations", rows: [][]driver.Value{{h1}}},
			{match: "SELECT checksum FROM ep_migrations", rows: [][]driver.Value{{h2}}},
			{match: "FROM ep_imports", rows: nil},
			{match: "INSERT INTO ep_tenants"},
			{match: "INSERT INTO ep_members"},
			{match: "INSERT INTO ep_targets"},
			{match: "INSERT INTO ep_subscriptions"},
			{match: "INSERT INTO ep_subscription_targets"},
			{match: "INSERT INTO ep_rooms"},
			{match: "INSERT INTO ep_events"},
			{match: "INSERT INTO ep_notification_jobs"},
			{match: "INSERT INTO ep_imports"},
		}), nil
	}

	if _, err := Import(context.Background(), Config{}, root, snap, "owner-1", true); err != nil {
		t.Fatalf("Import happy path failed: %v", err)
	}
}

func TestWorkerHealthEndpointsReadyzAndMetrics(t *testing.T) {
	port := epFreePort(t)
	cfgPath := filepath.Join(t.TempDir(), "trpc_go.yaml")
	cfgYAML := fmt.Sprintf("global:\n  namespace: Platform\nserver:\n  app: live\n  server: platform\n  service:\n    - name: trpc.live.platform.API\n      ip: 127.0.0.1\n      port: %d\n      network: tcp\n      protocol: http\n", port)
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	db := newEPDB(t, nil)
	tel, err := observability.New(context.Background(), monitor.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tel.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- runWorker(ctx, cfgPath, db, tel, store.Events{DB: db}, store.Notifications{DB: db}, 7, func(ctx context.Context) error {
			<-ctx.Done()
			return nil
		})
	}()

	base := fmt.Sprintf("http://127.0.0.1:%d", port)
	deadline := time.Now().Add(5 * time.Second)
	ok := false
	for time.Now().Before(deadline) {
		resp, err := http.Get(base + "/readyz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				ok = true
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	if resp, err := http.Get(base + "/healthz"); err == nil {
		_ = resp.Body.Close()
	}
	if resp, err := http.Get(base + "/metrics"); err == nil {
		_ = resp.Body.Close()
	}
	cancel()
	<-done
	if !ok {
		t.Fatalf("worker /readyz never returned 200 at %s", base)
	}
}
