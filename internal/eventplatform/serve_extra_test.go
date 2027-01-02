package eventplatform

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

func epFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return p
}

func TestServeGracefulLifecycleAndBadConfig(t *testing.T) {
	if err := serve(context.Background(), filepath.Join(t.TempDir(), "missing.yaml"), http.NewServeMux()); err == nil {
		t.Fatal("expected error for missing trpc config")
	}

	apiPort := epFreePort(t)
	adminPort := epFreePort(t)
	for adminPort == apiPort {
		adminPort = epFreePort(t)
	}
	cfgPath := filepath.Join(t.TempDir(), "trpc_go.yaml")
	cfgYAML := fmt.Sprintf(`global:
  namespace: Platform
server:
  app: live
  server: platform
  max_close_wait_time: 2000
  admin:
    ip: 127.0.0.1
    port: %d
  service:
    - name: trpc.live.platform.API
      ip: 127.0.0.1
      port: %d
      network: tcp
      protocol: http
      timeout: 2000
plugins:
  log:
    default:
      - writer: console
        level: error
        formatter: json
`, 0, apiPort)
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- serve(ctx, cfgPath, mux) }()

	url := fmt.Sprintf("http://127.0.0.1:%d/healthz", apiPort)
	deadline := time.Now().Add(8 * time.Second)
	ok := false
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				ok = true
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	adminAddr := fmt.Sprintf("127.0.0.1:%d", adminPort)
	adminDeadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(adminDeadline) {
		conn, err := net.DialTimeout("tcp", adminAddr, 200*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not exit after cancel")
	}
	if !ok {
		t.Fatalf("serve never became healthy at %s", url)
	}
}

func TestImportErrorBranches(t *testing.T) {
	ctx := context.Background()
	if _, err := Import(ctx, Config{}, t.TempDir(), "", "owner", false); err == nil {
		t.Fatal("expected error when stopped=false")
	}
	if _, err := Import(ctx, Config{}, t.TempDir(), "", "", true); err == nil {
		t.Fatal("expected error when owner empty")
	}
	if _, err := Import(ctx, Config{}, t.TempDir(), "", "owner", true); err == nil {
		t.Fatal("expected error when config.yaml missing")
	}

	root := t.TempDir()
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
    webhook_env: FEISHU_WEBHOOK
    secret_env: FEISHU_WEBHOOK_SECRET
deployment:
  active: local
platform:
  storage: sqlite
  cache: memory
  queue: database
  role: both
`
	if err := os.WriteFile(filepath.Join(root, "config.yaml"), []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	// Missing snapshot file
	if _, err := Import(ctx, Config{}, root, filepath.Join(root, "missing.sqlite"), "owner", true); err == nil {
		t.Fatal("expected error for missing sqlite snapshot")
	}

	// Snapshot with >1 observations
	snap := filepath.Join(root, "multi.sqlite")
	db, err := sql.Open("sqlite", snap)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`
		CREATE TABLE observations (room INTEGER, live INTEGER, start TEXT, key TEXT);
		CREATE TABLE jobs (payload TEXT, status TEXT, attempts INTEGER, next INTEGER, expires INTEGER);
		INSERT INTO observations VALUES (1, 1, '2026-01-01T00:00:00Z', 'k1'), (2, 0, '', '');
	`)
	if err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	if _, err := Import(ctx, Config{}, root, snap, "owner", true); err == nil {
		t.Fatal("expected error for multi-room snapshot")
	}

	// Snapshot with 1 observation + bad JSON job payload
	snapBadJSON := filepath.Join(root, "badjson.sqlite")
	db2, err := sql.Open("sqlite", snapBadJSON)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db2.Exec(`
		CREATE TABLE observations (room INTEGER, live INTEGER, start TEXT, key TEXT);
		CREATE TABLE jobs (payload TEXT, status TEXT, attempts INTEGER, next INTEGER, expires INTEGER);
		INSERT INTO observations VALUES (1616, 1, '2026-01-01T00:00:00Z', 'k1');
		INSERT INTO jobs VALUES ('{bad-json', 'pending', 0, 1000, 2000);
	`)
	if err != nil {
		t.Fatal(err)
	}
	_ = db2.Close()
	if _, err := Import(ctx, Config{}, root, snapBadJSON, "owner", true); err == nil {
		t.Fatal("expected error for bad JSON job payload")
	}
}
