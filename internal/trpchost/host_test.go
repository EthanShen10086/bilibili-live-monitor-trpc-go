package trpchost

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/monitor"
)

func TestHTTPHealthAndStatus(t *testing.T) {
	root := t.TempDir()
	h := Handler(root)
	r := httptest.NewRecorder()
	h.ServeHTTP(r, httptest.NewRequest("GET", "/healthz", nil))
	if r.Code != 503 {
		t.Fatal(r.Code)
	}
	monitor.AtomicJSON(filepath.Join(root, "var/status.json"), monitor.Status{Running: true, State: "outside_window", Updated: time.Now().UnixMilli()})
	r = httptest.NewRecorder()
	h.ServeHTTP(r, httptest.NewRequest("GET", "/healthz", nil))
	if r.Code != 200 {
		t.Fatal(r.Code)
	}
	r = httptest.NewRecorder()
	h.ServeHTTP(r, httptest.NewRequest("POST", "/status", nil))
	if r.Code != 405 {
		t.Fatal(r.Code)
	}
	monitor.AtomicJSON(filepath.Join(root, "var/status.json"), monitor.Status{Running: true, State: "blocked", Updated: time.Now().UnixMilli()})
	r = httptest.NewRecorder()
	h.ServeHTTP(r, httptest.NewRequest("GET", "/healthz", nil))
	if r.Code != 503 {
		t.Fatal(r.Code)
	}
}

func TestFrameworkConfigLoopback(t *testing.T) {
	c, e := LoadConfig("../..")
	if e != nil || c.Server.Service[0].IP != "127.0.0.1" {
		t.Fatal(c, e)
	}
}

func TestFrameworkConfigRejectsNonLoopback(t *testing.T) {
	root := t.TempDir()
	yaml := "server:\n  service:\n    - name: trpc.live.monitor.Status\n      ip: 0.0.0.0\n      port: 19029\n      protocol: http\n  admin:\n    ip: 127.0.0.1\n    port: 19028\n"
	if err := os.WriteFile(filepath.Join(root, "trpc_go.yaml"), []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(root); err == nil || !strings.Contains(err.Error(), "loopback") {
		t.Fatal(err)
	}
}

func TestStatusCacheDoesNotCacheHealth(t *testing.T) {
	root := t.TempDir()
	cache := monitor.NewMemoryCache()
	h := HandlerWithCache(root, cache)
	monitor.AtomicJSON(filepath.Join(root, "var/status.json"), monitor.Status{Running: true, State: "healthy", Updated: time.Now().UnixMilli()})
	r := httptest.NewRecorder()
	h.ServeHTTP(r, httptest.NewRequest("GET", "/status", nil))
	if r.Code != 200 || r.Header().Get("Cache-Control") != "no-store" {
		t.Fatal(r.Code)
	}
	monitor.AtomicJSON(filepath.Join(root, "var/status.json"), monitor.Status{Running: false, State: "stopped", Updated: time.Now().UnixMilli()})
	r = httptest.NewRecorder()
	h.ServeHTTP(r, httptest.NewRequest("GET", "/healthz", nil))
	if r.Code != 503 {
		t.Fatal("health cached", r.Code)
	}
	monitor.AtomicJSON(filepath.Join(root, "var/status.json"), monitor.Status{Running: true, State: "standby", Updated: time.Now().UnixMilli()})
	r = httptest.NewRecorder()
	h.ServeHTTP(r, httptest.NewRequest("GET", "/healthz", nil))
	if r.Code != 200 {
		t.Fatal("healthy standby rejected", r.Code)
	}
}

func TestIndependentProbesAndMetrics(t *testing.T) {
	root := t.TempDir()
	if err := monitor.AtomicJSON(filepath.Join(root, "var/status.json"), monitor.Status{Running: true, State: "healthy", Updated: time.Now().UnixMilli(), NotificationState: "blocked"}); err != nil {
		t.Fatal(err)
	}
	h := HandlerWithMetrics(root, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("metric 1\n")) }))
	for path, code := range map[string]int{"/livez": 200, "/readyz": 503, "/healthz": 503, "/metrics": 200} {
		r := httptest.NewRecorder()
		h.ServeHTTP(r, httptest.NewRequest("GET", path, nil))
		if r.Code != code {
			t.Fatalf("%s: %d", path, r.Code)
		}
		r = httptest.NewRecorder()
		h.ServeHTTP(r, httptest.NewRequest("POST", path, nil))
		if r.Code != 405 {
			t.Fatalf("POST %s: %d", path, r.Code)
		}
	}
}

func TestRecoveryReturnsErrorAfterPanic(t *testing.T) {
	rsp, err := recovery(context.Background(), nil, func(context.Context, interface{}) (interface{}, error) { panic("sensitive") })
	if err == nil || rsp != nil || strings.Contains(err.Error(), "sensitive") {
		t.Fatal(rsp, err)
	}
}

func TestWatchdogRestartsStalledSchedulerButAcceptsProviderFailure(t *testing.T) {
	root := t.TempDir()
	now := time.Now().UnixMilli()
	monitor.AtomicJSON(filepath.Join(root, "var/status.json"), monitor.Status{Running: true, State: "blocked", Updated: now, Progress: now, NotificationState: "blocked"})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := watchProgress(ctx, root, 5*time.Millisecond, 0); err != nil {
		t.Fatal("provider failure should alert, not restart", err)
	}
	monitor.AtomicJSON(filepath.Join(root, "var/status.json"), monitor.Status{Running: true, State: "healthy", Updated: now, Progress: now - 91000})
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := watchProgress(ctx, root, 5*time.Millisecond, 0); err == nil {
		t.Fatal("stalled scheduler accepted")
	}
}
