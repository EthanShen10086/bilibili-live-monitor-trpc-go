package trpchost

import (
	"encoding/json"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/monitor"
)

// HTTP contract: /healthz and /status status codes, content types and redaction.
// The status file is written directly (as an older build would) so the check
// proves the HTTP layer masks secrets even for legacy unredacted files.
func TestHTTPStatusAndHealthzContractRedactsSecrets(t *testing.T) {
	root := t.TempDir()
	h := Handler(root)
	now := time.Now().UnixMilli()
	legacy := monitor.Status{
		Running: true, NotificationState: "sent", State: "healthy", Updated: now, Progress: now,
		LastError:         "GET failed Cookie: SESSDATA=http_sess_aaa; bili_jct=http_jct_bbb; DedeUserID=987654321",
		NotificationError: "webhook https://open.feishu.cn/open-apis/bot/v2/" + "hook/http-hook-ccc app_secret: http_secret_ddd",
		QueueError:        "Authorization: Bearer http_bearer_eee api_key=http_api_fff",
	}
	if err := monitor.AtomicJSON(filepath.Join(root, "var/status.json"), legacy); err != nil {
		t.Fatal(err)
	}

	r := httptest.NewRecorder()
	h.ServeHTTP(r, httptest.NewRequest("GET", "/status", nil))
	if r.Code != 200 {
		t.Fatalf("/status = %d, want 200", r.Code)
	}
	if ct := r.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("/status Content-Type = %q", ct)
	}
	body := r.Body.String()
	for _, leak := range []string{"http_sess_aaa", "http_jct_bbb", "987654321", "http-hook-ccc", "http_secret_ddd", "http_bearer_eee", "http_api_fff"} {
		if strings.Contains(body, leak) {
			t.Errorf("/status leaked %q: %s", leak, body)
		}
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(body), &decoded); err != nil {
		t.Fatalf("/status is not JSON: %v", err)
	}
	for _, key := range []string{"running", "updated_at", "pid", "last_error", "notification_error", "queue_error"} {
		if _, ok := decoded[key]; !ok {
			t.Errorf("/status missing field %q: %s", key, body)
		}
	}
	if decoded["running"] != true {
		t.Errorf("/status running field changed: %v", decoded["running"])
	}

	r = httptest.NewRecorder()
	h.ServeHTTP(r, httptest.NewRequest("POST", "/status", nil))
	if r.Code != 405 {
		t.Errorf("POST /status = %d, want 405", r.Code)
	}

	// Health is evaluated on a clean snapshot: error fields above intentionally make the worker unhealthy.
	clean := monitor.Status{Running: true, NotificationState: "sent", State: "healthy", Updated: time.Now().UnixMilli()}
	if err := monitor.AtomicJSON(filepath.Join(root, "var/status.json"), clean); err != nil {
		t.Fatal(err)
	}
	r = httptest.NewRecorder()
	h.ServeHTTP(r, httptest.NewRequest("GET", "/healthz", nil))
	if r.Code != 200 || strings.TrimSpace(r.Body.String()) != "ok" {
		t.Errorf("/healthz = %d %q, want 200 ok", r.Code, r.Body.String())
	}
	r = httptest.NewRecorder()
	h.ServeHTTP(r, httptest.NewRequest("POST", "/healthz", nil))
	if r.Code != 405 {
		t.Errorf("POST /healthz = %d, want 405", r.Code)
	}

	// Stale heartbeat -> 503; missing status file -> 503 on both endpoints.
	stale := legacy
	stale.Updated = time.Now().Add(-time.Minute).UnixMilli()
	stale.Progress = stale.Updated
	if err := monitor.AtomicJSON(filepath.Join(root, "var/status.json"), stale); err != nil {
		t.Fatal(err)
	}
	r = httptest.NewRecorder()
	h.ServeHTTP(r, httptest.NewRequest("GET", "/healthz", nil))
	if r.Code != 503 {
		t.Errorf("stale /healthz = %d, want 503", r.Code)
	}
	empty := Handler(t.TempDir())
	for _, path := range []string{"/healthz", "/status"} {
		r = httptest.NewRecorder()
		empty.ServeHTTP(r, httptest.NewRequest("GET", path, nil))
		if r.Code != 503 {
			t.Errorf("missing status %s = %d, want 503", path, r.Code)
		}
	}
}
