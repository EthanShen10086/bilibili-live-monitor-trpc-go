package observability

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/monitor"
)

func TestContract_SLIMetricsExposedOnPrometheusEndpoint(t *testing.T) {
	tel, err := New(context.Background(), monitor.Config{})
	if err != nil {
		t.Fatalf("new telemetry: %v", err)
	}
	defer func() { _ = tel.Close() }()

	tel.RecordNotification("ok")
	tel.RecordNotification("retry")
	tel.RecordNotification("failed")
	tel.RecordNotification("dropped")
	tel.RecordRPCDispatch("start", "ok")
	tel.RecordRPCDispatch("stop", "failed")
	tel.RecordPollOutcome("ok")
	tel.RecordPollOutcome("risk")
	tel.SetBlindSpotSeconds(35 * time.Second)

	rr := httptest.NewRecorder()
	tel.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 on /metrics, got %d", rr.Code)
	}
	body := rr.Body.String()
	for _, want := range []string{
		`live_monitor_notification_total{status="ok"} 1`,
		`live_monitor_notification_total{status="retry"} 1`,
		`live_monitor_notification_total{status="failed"} 1`,
		`live_monitor_notification_total{status="dropped"} 1`,
		`live_monitor_rpc_dispatch_total{action="start",status="ok"} 1`,
		`live_monitor_rpc_dispatch_total{action="stop",status="failed"} 1`,
		`live_monitor_poll_total{outcome="ok"} 1`,
		`live_monitor_poll_total{outcome="risk"} 1`,
		`live_monitor_blind_spot_seconds 35`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing SLI metric line %q in /metrics output", want)
		}
	}
}
