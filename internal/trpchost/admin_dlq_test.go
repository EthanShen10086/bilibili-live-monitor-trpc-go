package trpchost

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/monitor"
)

func adminTestRequest(method, target string, body io.Reader) *http.Request {
	r := httptest.NewRequest(method, target, body)
	r.Host = "127.0.0.1:19029"
	return r
}

func TestAdminDLQRejectsCrossOriginAndMalformedReplay(t *testing.T) {
	h := Handler(t.TempDir())
	for _, tc := range []struct {
		name, header, value, body string
		want                      int
	}{
		{"origin", "Origin", "https://example.org", "", http.StatusForbidden},
		{"fetch-site", "Sec-Fetch-Site", "cross-site", "", http.StatusForbidden},
		{"malformed", "", "", "{bad", http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := adminTestRequest(http.MethodPost, "/admin/dlq/replay", strings.NewReader(tc.body))
			if tc.header != "" {
				req.Header.Set(tc.header, tc.value)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("got %d, want %d", rec.Code, tc.want)
			}
		})
	}
	req := adminTestRequest(http.MethodGet, "/admin/dlq", nil)
	req.Host = "example.org"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("unexpected host: got %d", rec.Code)
	}
}

func TestAdminDLQListAndReplayEndpoints(t *testing.T) {
	root := t.TempDir()
	db, err := monitor.OpenStore(filepath.Join(root, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if _, err := db.Observe(monitor.Observation{RoomID: 1616, Live: true, Start: "s1", At: now.UnixMilli()}, false, 30); err != nil {
		t.Fatal(err)
	}
	job, err := db.Due(now.Add(time.Second))
	if err != nil || job == nil {
		t.Fatalf("expected due job: %v %v", job, err)
	}
	if err := db.Failed(job, &monitor.RemoteError{Service: "Feishu", Code: "19024", Retry: false}, now); err != nil {
		t.Fatal(err)
	}
	db.Close()

	h := Handler(root)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, adminTestRequest(http.MethodPost, "/admin/dlq", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, adminTestRequest(http.MethodGet, "/admin/dlq/replay", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, adminTestRequest(http.MethodGet, "/admin/dlq?limit=10", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var listRes monitor.DLQListResult
	if err := json.Unmarshal(rec.Body.Bytes(), &listRes); err != nil {
		t.Fatal(err)
	}
	if listRes.Total != 1 || len(listRes.SQLite) != 1 || listRes.SQLite[0].Key != job.Key {
		t.Fatalf("unexpected dlq list: %+v", listRes)
	}

	rec = httptest.NewRecorder()
	payload, _ := json.Marshal(map[string]any{"key": job.Key, "limit": 10})
	h.ServeHTTP(rec, adminTestRequest(http.MethodPost, "/admin/dlq/replay", bytes.NewReader(payload)))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 replay, got %d: %s", rec.Code, rec.Body.String())
	}
	var repRes monitor.DLQReplayResult
	if err := json.Unmarshal(rec.Body.Bytes(), &repRes); err != nil {
		t.Fatal(err)
	}
	if repRes.SQLiteReplayed != 1 || repRes.TotalReplayed != 1 {
		t.Fatalf("unexpected replay result: %+v", repRes)
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, adminTestRequest(http.MethodGet, "/admin/dlq", nil))
	if err := json.Unmarshal(rec.Body.Bytes(), &listRes); err != nil {
		t.Fatal(err)
	}
	if listRes.Total != 0 {
		t.Fatalf("expected empty dlq after replay, got %+v", listRes)
	}
}

func TestAdminDLQProtectedByStatusToken(t *testing.T) {
	t.Setenv(StatusTokenEnv, "secret-token-123")
	h := Handler(t.TempDir())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, adminTestRequest(http.MethodGet, "/admin/dlq", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rec.Code)
	}
	req := adminTestRequest(http.MethodGet, "/admin/dlq", nil)
	req.Header.Set("Authorization", "Bearer secret-token-123")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 with valid token, got %d", rec.Code)
	}
}

func TestWatchProgressAndRecoveryFilter(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := watchProgress(ctx, t.TempDir(), 5*time.Millisecond, 0); err != nil {
		t.Fatalf("expected nil on cancel, got %v", err)
	}
	if err := watchProgress(context.Background(), t.TempDir(), 5*time.Millisecond, 0); err == nil {
		t.Fatal("expected watchdog error when status missing")
	}

	rsp, err := recovery(context.Background(), nil, func(context.Context, interface{}) (interface{}, error) {
		panic("boom")
	})
	if rsp != nil || err == nil {
		t.Fatalf("expected recovered error, got rsp=%v err=%v", rsp, err)
	}
	okRsp, okErr := recovery(context.Background(), nil, func(context.Context, interface{}) (interface{}, error) {
		return "ok", nil
	})
	if okRsp != "ok" || okErr != nil {
		t.Fatalf("expected pass-through, got %v %v", okRsp, okErr)
	}
	_, errPass := recovery(context.Background(), nil, func(context.Context, interface{}) (interface{}, error) {
		return nil, errors.New("biz")
	})
	if errPass == nil {
		t.Fatal("expected business error pass-through")
	}
}

func TestLoadConfigValidationCases(t *testing.T) {
	cases := []string{
		"not: [valid: yaml",
		"server:\n  service: []\n",
		"server:\n  admin:\n    ip: 127.0.0.1\n    port: 19030\n  service:\n    - name: trpc.live.monitor.Status\n      protocol: http\n      ip: 0.0.0.0\n      port: 19029\n",
		"server:\n  admin:\n    ip: 127.0.0.1\n    port: 19029\n  service:\n    - name: trpc.live.monitor.Status\n      protocol: http\n      ip: 127.0.0.1\n      port: 19029\n",
		"server:\n  admin:\n    ip: 127.0.0.1\n    port: 19030\n  service:\n    - name: trpc.live.monitor.Status\n      protocol: http\n      ip: 127.0.0.1\n      address: 127.0.0.1:19029\n      port: 19029\n",
	}
	for i, body := range cases {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "trpc_go.yaml"), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadConfig(dir); err == nil {
			t.Fatalf("case %d: expected LoadConfig error", i)
		}
	}
}

type memCache struct {
	data map[string][]byte
}

func (m *memCache) Get(_ context.Context, k string) ([]byte, bool) {
	v, ok := m.data[k]
	return v, ok
}

func (m *memCache) Put(_ context.Context, k string, v []byte, _ time.Duration) {
	m.data[k] = v
}
func (m *memCache) Close() error { return nil }

func TestHandlerCacheMetricsMethodsAndValidLoadConfig(t *testing.T) {
	root := t.TempDir()
	now := time.Now()
	st := monitor.Status{Running: true, State: "watching", Updated: now.UnixMilli(), Progress: now.UnixMilli(), NotificationState: "healthy"}
	if err := monitor.AtomicJSON(filepath.Join(root, "var/status.json"), st); err != nil {
		t.Fatal(err)
	}
	cache := &memCache{data: map[string][]byte{}}
	metrics := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("metric_ok 1\n"))
	})
	h := HandlerWithMetrics(root, cache, metrics)

	// First /status populates cache, second hits cache
	for i := 0; i < 2; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, adminTestRequest(http.MethodGet, "/status", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("pass %d: expected 200 /status, got %d", i, rec.Code)
		}
	}
	// Method checks
	for _, path := range []string{"/status", "/metrics", "/livez", "/readyz", "/healthz"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, adminTestRequest(http.MethodPost, path, nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("POST %s: expected 405, got %d", path, rec.Code)
		}
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, adminTestRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics: got %d", rec.Code)
	}
	// Valid LoadConfig
	validCfg := "server:\n  admin:\n    ip: 127.0.0.1\n    port: 19030\n  service:\n    - name: trpc.live.monitor.Status\n      protocol: http\n      ip: 127.0.0.1\n      port: 19029\n"
	if err := os.WriteFile(filepath.Join(root, "trpc_go.yaml"), []byte(validCfg), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(root); err != nil {
		t.Fatalf("expected valid LoadConfig, got %v", err)
	}
	_ = HandlerWithCache(root, cache)
}
