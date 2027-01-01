package trpchost

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/monitor"
)

func TestRunValidationAndAdminDLQEdgeCases(t *testing.T) {
	// Run fails cleanly on missing config
	if err := Run(context.Background(), monitor.Options{Root: t.TempDir()}); err == nil {
		t.Fatal("expected Run error on missing config")
	}
	// LoadConfig fails on missing trpc_go.yaml
	if _, err := LoadConfig(t.TempDir()); err == nil {
		t.Fatal("expected LoadConfig error")
	}
	// parseLimitQuery edge cases
	if got := parseLimitQuery(httptest.NewRequest("GET", "/admin/dlq?limit=25", nil)); got != 25 {
		t.Fatalf("expected 25, got %d", got)
	}
	if got := parseLimitQuery(httptest.NewRequest("GET", "/admin/dlq?limit=bad", nil)); got != 50 {
		t.Fatalf("expected 50, got %d", got)
	}
	// allowAdminDLQ rejects non-loopback host
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "http://example.com/admin/dlq", nil)
	req.Host = "example.com"
	if allowAdminDLQ(rec, req) || rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-loopback host, got %d", rec.Code)
	}
	// adminDLQConfig missing config returns empty default, invalid YAML returns error
	if _, err := adminDLQConfig(t.TempDir()); err != nil {
		t.Fatalf("unexpected adminDLQConfig error on missing file: %v", err)
	}
	badCfgDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(badCfgDir, "config.yaml"), []byte(":::bad_yaml:::"), 0o600)
	if _, err := adminDLQConfig(badCfgDir); err == nil {
		t.Fatal("expected adminDLQConfig error on invalid YAML")
	}
	// HandlerWithMetrics exposes /metrics when provided
	root := t.TempDir()
	h := HandlerWithMetrics(root, nil, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("metrics_ok"))
	}))
	rm := httptest.NewRecorder()
	h.ServeHTTP(rm, httptest.NewRequest("GET", "/metrics", nil))
	if rm.Code != http.StatusOK {
		t.Fatalf("expected 200 on /metrics, got %d", rm.Code)
	}
	// LoadConfig rejects missing admin loopback
	badDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(badDir, "trpc_go.yaml"), []byte("server:\n  service: []\n"), 0o600)
	if _, err := LoadConfig(badDir); err == nil {
		t.Fatal("expected LoadConfig error for empty services")
	}
}
