package observability

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/monitor"
)

type fastTimer struct {
	ch chan time.Time
}

func (t *fastTimer) Channel() <-chan time.Time { return t.ch }
func (t *fastTimer) Stop() bool                { return true }

type fastClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFastClock(start time.Time) *fastClock { return &fastClock{now: start} }

func (c *fastClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fastClock) NewTimer(d time.Duration) monitor.Timer {
	c.mu.Lock()
	if d < time.Millisecond {
		d = time.Millisecond
	}
	if d > 5*time.Minute {
		d = 5 * time.Minute
	}
	c.now = c.now.Add(d)
	now := c.now
	c.mu.Unlock()
	ch := make(chan time.Time, 1)
	go func() { time.Sleep(2 * time.Millisecond); ch <- now }()
	return &fastTimer{ch: ch}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func jsonResponse(status int, body string, headers map[string]string) *http.Response {
	h := make(http.Header)
	h.Set("Content-Type", "application/json")
	for k, v := range headers {
		h.Set(k, v)
	}
	return &http.Response{
		StatusCode: status,
		Header:     h,
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func faultTestConfig(t *testing.T, roomID int64) monitor.Config {
	t.Helper()
	t.Setenv("TEST_FEISHU_WEBHOOK", "https://open.feishu.cn/open-apis/bot/v2/hook/test")
	t.Setenv("TEST_FEISHU_SECRET", "test-fault-secret")
	one := 1
	var c monitor.Config
	c.Subscription.RoomID = roomID
	c.Detector.Mode = "polling"
	c.Detector.Polling.Interval = &one
	c.Detector.Polling.Timeout = 2
	c.Schedule.Timezone = "Asia/Shanghai"
	c.Schedule.Start = "00:00"
	c.Schedule.End = "23:59"
	c.Schedule.Weekdays = []int{1, 2, 3, 4, 5, 6, 7}
	c.Notification.Mode = "feishu_group"
	c.Notification.TTL = 60
	c.Notification.Group.Webhook = "TEST_FEISHU_WEBHOOK"
	c.Notification.Group.Secret = "TEST_FEISHU_SECRET"
	c.Deployment.Active = "local"
	return c
}

func scrapeMetrics(t *testing.T, tel *Telemetry) string {
	t.Helper()
	rec := httptest.NewRecorder()
	tel.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d", rec.Code)
	}
	return rec.Body.String()
}

func metricFloat(t *testing.T, body, prefix string) float64 {
	t.Helper()
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, prefix) {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				v, err := strconv.ParseFloat(fields[len(fields)-1], 64)
				if err != nil {
					t.Fatalf("parse metric %q: %v", line, err)
				}
				return v
			}
		}
	}
	t.Fatalf("metric %q not found in scrape", prefix)
	return 0
}

func liveRoomBody(roomID int64, liveStatus int, startTime string) string {
	return fmt.Sprintf(`{"code":0,"data":{"room_id":%d,"short_id":%d,"live_status":%d,"title":"Fault Test Live","live_time":"%s","uname":"Tester","uid":1001}}`, roomID, roomID, liveStatus, startTime)
}

func TestFaultInjectionBilibiliRiskControlAndBackoff(t *testing.T) {
	const roomID int64 = 9001001
	c := faultTestConfig(t, roomID)
	tel, err := New(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()

	var biliCalls atomic.Int32
	var feishuSent atomic.Int32
	var sawBackoff atomic.Bool
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	h := monitor.NewHTTP()
	h.SetObserver(tel)
	h.Client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if strings.Contains(r.URL.Host, "bilibili.com") {
			step := biliCalls.Add(1)
			switch step {
			case 1:
				return jsonResponse(http.StatusPreconditionFailed, `{"code":-412}`, nil), nil
			case 2:
				return jsonResponse(http.StatusOK, `{"code":-352,"message":"risk"}`, nil), nil
			case 3:
				return jsonResponse(http.StatusTooManyRequests, `{"code":-509}`, map[string]string{"Retry-After": "10"}), nil
			case 4:
				return nil, errors.New("simulated network timeout")
			default:
				// Check that backoff gauge was set > 0 before recovery.
				if metricFloat(t, scrapeMetrics(t, tel), "live_monitor_bili_risk_backoff_seconds ") > 0 {
					sawBackoff.Store(true)
				}
				return jsonResponse(http.StatusOK, liveRoomBody(roomID, 1, "2026-12-31 12:00:00"), nil), nil
			}
		}
		feishuSent.Add(1)
		return jsonResponse(http.StatusOK, `{"code":0}`, nil), nil
	})

	clock := newFastClock(time.Now().Add(time.Second))
	root := t.TempDir()
	go func() {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if feishuSent.Load() >= 1 && biliCalls.Load() >= 6 {
				cancel()
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		cancel()
	}()

	if err := monitor.RunWithDependencies(ctx, root, c, h, monitor.Dependencies{Clock: clock, Observer: tel}); err != nil {
		t.Fatal(err)
	}
	if !sawBackoff.Load() {
		t.Fatal("expected live_monitor_bili_risk_backoff_seconds > 0 during risk backoff")
	}
	if feishuSent.Load() != 1 {
		t.Fatalf("feishuSent = %d, want 1", feishuSent.Load())
	}

	body := scrapeMetrics(t, tel)
	for _, want := range []string{
		`live_monitor_bili_risk_events_total{code="412",endpoint="room_get_info"} 1`,
		`live_monitor_bili_risk_events_total{code="-352",endpoint="room_get_info"} 1`,
		`live_monitor_bili_risk_events_total{code="429",endpoint="room_get_info"} 1`,
		`live_monitor_bili_api_requests_total{endpoint="room_get_info",outcome="risk"} 3`,
		`live_monitor_bili_api_requests_total{endpoint="room_get_info",outcome="timeout"} 1`,
		`live_monitor_bili_risk_backoff_seconds 0`,
		`live_monitor_feishu_requests_total{outcome="ok"} 1`,
		`live_monitor_pending_jobs 0`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing expected metric %q\n--- metrics ---\n%s", want, body)
		}
	}
	if metricFloat(t, body, "live_monitor_poll_duration_seconds_count ") < 5 {
		t.Fatalf("expected >= 5 poll duration observations")
	}
	if metricFloat(t, body, "live_monitor_process_rss_bytes ") <= 0 {
		t.Fatalf("expected positive live_monitor_process_rss_bytes")
	}
	if metricFloat(t, body, "live_monitor_process_start_time_seconds ") <= 0 {
		t.Fatalf("expected positive live_monitor_process_start_time_seconds")
	}
}

func TestFaultInjectionFeishuTimeoutAnd5xxRetry(t *testing.T) {
	const roomID int64 = 9001002
	c := faultTestConfig(t, roomID)
	tel, err := New(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()

	var feishuCalls atomic.Int32
	var feishuOK atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	h := monitor.NewHTTP()
	h.SetObserver(tel)
	h.Client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if strings.Contains(r.URL.Host, "bilibili.com") {
			return jsonResponse(http.StatusOK, liveRoomBody(roomID, 1, "2026-12-31 12:00:00"), nil), nil
		}
		attempt := feishuCalls.Add(1)
		switch attempt {
		case 1:
			return jsonResponse(http.StatusServiceUnavailable, `{"code":503}`, nil), nil
		case 2:
			return nil, errors.New("simulated feishu timeout")
		default:
			feishuOK.Add(1)
			return jsonResponse(http.StatusOK, `{"code":0}`, nil), nil
		}
	})

	clock := newFastClock(time.Now().Add(time.Second))
	root := t.TempDir()
	go func() {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if feishuOK.Load() >= 1 {
				time.Sleep(30 * time.Millisecond)
				cancel()
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		cancel()
	}()

	if err := monitor.RunWithDependencies(ctx, root, c, h, monitor.Dependencies{Clock: clock, Observer: tel}); err != nil {
		t.Fatal(err)
	}
	if feishuCalls.Load() != 3 || feishuOK.Load() != 1 {
		t.Fatalf("feishuCalls=%d feishuOK=%d, want 3 and 1", feishuCalls.Load(), feishuOK.Load())
	}
	body := scrapeMetrics(t, tel)
	for _, want := range []string{
		`live_monitor_feishu_requests_total{outcome="http_5xx"} 1`,
		`live_monitor_feishu_requests_total{outcome="timeout"} 1`,
		`live_monitor_feishu_requests_total{outcome="ok"} 1`,
		`live_monitor_feishu_duration_seconds_count 3`,
		`live_monitor_publish_to_push_seconds_count{event="live_catchup"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing expected metric %q", want)
		}
	}
}

func TestRestartRecoveryZeroMissedAndZeroDuplicate(t *testing.T) {
	const roomID int64 = 9001003
	c := faultTestConfig(t, roomID)
	root := t.TempDir()
	baseTime := time.Now().Add(time.Second)

	// Phase 1: worker #1 detects live room, Feishu fails with 500, worker stops.
	tel1, err := New(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	defer tel1.Close()
	var phase1Attempts atomic.Int32
	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	h1 := monitor.NewHTTP()
	h1.SetObserver(tel1)
	h1.Client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if strings.Contains(r.URL.Host, "bilibili.com") {
			return jsonResponse(http.StatusOK, liveRoomBody(roomID, 1, "2026-12-31 12:59:50"), nil), nil
		}
		phase1Attempts.Add(1)
		cancel1()
		return jsonResponse(http.StatusInternalServerError, `{"code":500}`, nil), nil
	})
	if err := monitor.RunWithDependencies(ctx1, root, c, h1, monitor.Dependencies{Clock: newFastClock(baseTime), Observer: tel1}); err != nil {
		t.Fatal(err)
	}
	if phase1Attempts.Load() < 1 {
		t.Fatal("expected at least 1 delivery attempt before restart")
	}

	// Verify durable pending job persisted in SQLite before restart.
	store, err := monitor.OpenStore(filepath.Join(root, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	counts, err := store.Counts()
	if err != nil {
		t.Fatal(err)
	}
	_ = store.Close()
	if counts["pending"] != 1 || counts["sent"] != 0 {
		t.Fatalf("pre-restart counts = %+v, want pending=1 sent=0", counts)
	}

	// Phase 2: worker #2 reopens SQLite state; Feishu recovers; room stays live across multiple polls.
	tel2, err := New(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	defer tel2.Close()
	var phase2Polls atomic.Int32
	var phase2Delivered atomic.Int32
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	h2 := monitor.NewHTTP()
	h2.SetObserver(tel2)
	h2.Client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if strings.Contains(r.URL.Host, "bilibili.com") {
			phase2Polls.Add(1)
			return jsonResponse(http.StatusOK, liveRoomBody(roomID, 1, "2026-12-31 12:59:50"), nil), nil
		}
		phase2Delivered.Add(1)
		return jsonResponse(http.StatusOK, `{"code":0}`, nil), nil
	})
	go func() {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if phase2Delivered.Load() >= 1 && phase2Polls.Load() >= 3 {
				cancel2()
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		cancel2()
	}()
	if err := monitor.RunWithDependencies(ctx2, root, c, h2, monitor.Dependencies{Clock: newFastClock(baseTime.Add(30 * time.Second)), Observer: tel2}); err != nil {
		t.Fatal(err)
	}
	if phase2Delivered.Load() != 1 {
		t.Fatalf("phase2Delivered = %d, want exactly 1 (zero missed, zero duplicate)", phase2Delivered.Load())
	}
	body := scrapeMetrics(t, tel2)
	for _, want := range []string{`live_monitor_pending_jobs 0`, `live_monitor_jobs{state="sent"} 1`} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing expected post-restart metric %q", want)
		}
	}
}
