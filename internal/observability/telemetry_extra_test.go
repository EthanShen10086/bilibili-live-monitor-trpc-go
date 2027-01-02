package observability

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/monitor"
)

func TestTelemetryMQAndProviderAndRSSCache(t *testing.T) {
	var cfg monitor.Config
	tel, err := New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tel.Close() }()

	if tel.Provider() == nil {
		t.Fatal("expected non-nil tracer provider")
	}
	tel.SetMQConnected(true)
	tel.SetMQConnected(false)
	tel.SetMQConnected(true)
	tel.RecordMQMessage("publish", "ok")
	tel.RecordMQMessage("consume", "error")

	// Exercise repeated MQ transitions

	// Scrape metrics twice to hit rssCache warm & cold paths
	rec := httptest.NewRecorder()
	tel.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "live_monitor_mq_connected 1") {
		t.Fatalf("expected live_monitor_mq_connected 1 in metrics")
	}
	rec2 := httptest.NewRecorder()
	tel.Handler().ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec2.Code != http.StatusOK {
		t.Fatalf("expected 200 on second scrape, got %d", rec2.Code)
	}
}
