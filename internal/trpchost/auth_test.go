package trpchost

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/monitor"
)

func TestStatusAuthOptionalAndConstantTime(t *testing.T) {
	root := t.TempDir()
	now := time.Now().UnixMilli()
	if err := monitor.AtomicJSON(filepath.Join(root, "var/status.json"), monitor.Status{Running: true, State: "healthy", Updated: now, Progress: now}); err != nil {
		t.Fatal(err)
	}

	t.Setenv(StatusTokenEnv, "")
	open := HandlerWithMetrics(root, nil, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("metric 1\n")) }))
	r := httptest.NewRecorder()
	open.ServeHTTP(r, httptest.NewRequest(http.MethodGet, "/status", nil))
	if r.Code != 200 {
		t.Fatalf("default /status = %d", r.Code)
	}

	t.Setenv(StatusTokenEnv, "status-token-value")
	h := HandlerWithMetrics(root, nil, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("metric 1\n")) }))
	for _, path := range []string{"/livez", "/readyz", "/healthz"} {
		r = httptest.NewRecorder()
		h.ServeHTTP(r, httptest.NewRequest(http.MethodGet, path, nil))
		if r.Code != 200 {
			t.Fatalf("%s probe blocked: %d", path, r.Code)
		}
	}
	for _, path := range []string{"/status", "/metrics"} {
		r = httptest.NewRecorder()
		h.ServeHTTP(r, httptest.NewRequest(http.MethodGet, path, nil))
		if r.Code != http.StatusUnauthorized {
			t.Fatalf("%s without token = %d", path, r.Code)
		}
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer wrong-token-value")
		r = httptest.NewRecorder()
		h.ServeHTTP(r, req)
		if r.Code != http.StatusUnauthorized {
			t.Fatalf("%s wrong token = %d", path, r.Code)
		}
		req = httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer status-token-value")
		r = httptest.NewRecorder()
		h.ServeHTTP(r, req)
		if r.Code != 200 {
			t.Fatalf("%s bearer = %d", path, r.Code)
		}
		req = httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-Monitor-Token", "status-token-value")
		r = httptest.NewRecorder()
		h.ServeHTTP(r, req)
		if r.Code != 200 {
			t.Fatalf("%s header token = %d", path, r.Code)
		}
	}
	if tokenEqual("status-token-value", "status-token-value") != true || tokenEqual("short", "status-token-value") {
		t.Fatal("token comparison")
	}
}
