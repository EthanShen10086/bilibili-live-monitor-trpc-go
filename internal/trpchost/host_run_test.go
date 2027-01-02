package trpchost

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/monitor"
)

func freeLoopbackPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func TestRunGracefulLifecycleAndErrors(t *testing.T) {
	// 1. Error path: missing config.yaml -> PrepareRun fails
	emptyDir := t.TempDir()
	if err := Run(context.Background(), monitor.Options{Root: emptyDir, Managed: "local"}); err == nil {
		t.Fatal("expected error for empty root")
	}

	// 2. Error path: valid config.yaml but missing trpc_go.yaml -> LoadConfig fails
	root := t.TempDir()
	t.Setenv("TEST_TRPC_RUN_WEBHOOK", "https://open.feishu.cn/open-apis/bot/v2/hook/trpc")
	t.Setenv("TEST_TRPC_RUN_SECRET", "test-secret")
	cfgYAML := `subscription:
  room_id: 1616
detector:
  mode: polling
  polling:
    interval_minutes: 5
    notified_live_interval_minutes: 10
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
    webhook_env: TEST_TRPC_RUN_WEBHOOK
    secret_env: TEST_TRPC_RUN_SECRET
deployment:
  active: local
  local:
    confirm_each_boot: false
platform:
  storage: sqlite
  cache: memory
  queue: database
  role: both
`
	if err := os.WriteFile(filepath.Join(root, "config.yaml"), []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Run(context.Background(), monitor.Options{Root: root, Managed: "local"}); err == nil {
		t.Fatal("expected error when trpc_go.yaml is missing")
	}

	// 3. Happy path: valid config.yaml + ephemeral loopback trpc_go.yaml -> /healthz 200 -> cancel
	statusPort := freeLoopbackPort(t)
	adminPort := freeLoopbackPort(t)
	for adminPort == statusPort {
		adminPort = freeLoopbackPort(t)
	}
	trpcYAML := fmt.Sprintf(`global:
  namespace: Development
  local_ip: 127.0.0.1
server:
  app: live
  server: monitor
  max_close_wait_time: 2000
  filter:
    - monitor_recovery
  admin:
    ip: 127.0.0.1
    port: %d
  service:
    - name: trpc.live.monitor.Status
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
`, adminPort, statusPort)
	if err := os.WriteFile(filepath.Join(root, "trpc_go.yaml"), []byte(trpcYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, monitor.Options{Root: root, Managed: "local"})
	}()

	url := fmt.Sprintf("http://127.0.0.1:%d/healthz", statusPort)
	deadline := time.Now().Add(8 * time.Second)
	healthy := false
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				healthy = true
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	adminURL := fmt.Sprintf("http://127.0.0.1:%d/cmds", adminPort)
	adminReady := false
	adminDeadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(adminDeadline) {
		resp, err := http.Get(adminURL)
		if err == nil {
			_ = resp.Body.Close()
			adminReady = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !adminReady {
		t.Fatal("admin HTTP server never answered")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil && !strings.Contains(err.Error(), "context canceled") {
			t.Fatalf("unexpected Run error: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not exit after cancel")
	}
	if !healthy {
		t.Fatalf("server never became healthy at %s", url)
	}
}

func TestAdminDLQErrorBranches(t *testing.T) {
	badRoot := t.TempDir()
	if err := os.WriteFile(filepath.Join(badRoot, "config.yaml"), []byte(":::bad yaml"), 0o600); err != nil {
		t.Fatal(err)
	}
	h := Handler(badRoot)

	// Invalid config returns 503 on list & replay
	req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:19029/admin/dlq?limit=10", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on bad config dlq list, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "http://127.0.0.1:19029/admin/dlq/replay", strings.NewReader("{}"))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on bad config dlq replay, got %d", rec.Code)
	}

	// Wrong methods
	req = httptest.NewRequest(http.MethodPost, "http://127.0.0.1:19029/admin/dlq", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "http://127.0.0.1:19029/admin/dlq/replay", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}

	// Cross-origin Sec-Fetch-Site and Origin rejected
	req = httptest.NewRequest(http.MethodGet, "http://127.0.0.1:19029/admin/dlq", nil)
	req.Header.Set("Sec-Fetch-Site", "cross-site")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-site, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "http://127.0.0.1:19029/admin/dlq", nil)
	req.Header.Set("Origin", "https://evil.example.com")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for foreign origin, got %d", rec.Code)
	}
}
