package monitor

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestSmoke_LiveStartAndEndFeishuCardPush verifies live-start and live-end
// Feishu card rendering, HMAC signing, and delivery against a local mock webhook.
func TestSmoke_LiveStartAndEndFeishuCardPush(t *testing.T) {
	var received []map[string]any
	fakeFeishu := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var msg map[string]any
		if err := json.Unmarshal(body, &msg); err != nil {
			t.Errorf("unmarshal body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		received = append(received, msg)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"StatusCode":0,"code":0,"msg":"success"}`))
	}))
	defer fakeFeishu.Close()

	startAt := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	endAt := startAt.Add(95 * time.Minute)
	startNotice := Notice{
		Observation: Observation{
			RoomID: 23564349,
			Live:   true,
			Title:  "今晚复盘港股与红利资产",
			Start:  startAt.Format(time.RFC3339),
			At:     startAt.Add(5 * time.Second).UnixMilli(),
		},
	}
	endNotice := Notice{
		Observation: Observation{
			RoomID: 23564349,
			Live:   false,
			Title:  "今晚复盘港股与红利资产",
			Start:  startAt.Format(time.RFC3339),
			At:     endAt.Add(5 * time.Second).UnixMilli(),
		},
		Kind:    "end",
		EndedAt: endAt.UnixMilli(),
	}

	startView := BuildNoticeView(startNotice, 23564349, "史诗级韭菜")
	endView := BuildNoticeView(endNotice, 23564349, "史诗级韭菜")
	if startView.End || !endView.End {
		t.Fatalf("unexpected End flags: start=%v end=%v", startView.End, endView.End)
	}
	if !strings.Contains(endView.Duration, "1 小时 35 分钟") {
		t.Fatalf("unexpected live duration: %q", endView.Duration)
	}
	if !strings.Contains(startView.Text(), "23564349") || !strings.Contains(endView.Text(), "23564349") {
		t.Fatalf("notice text missing room id")
	}

	var cfg Config
	cfg.Notification.Mode = "feishu_group"
	cfg.Notification.Format = "card"
	cfg.Notification.Group.Webhook = "SMOKE_WEBHOOK"
	cfg.Notification.Group.Secret = "SMOKE_SECRET"
	feishu := &Feishu{
		Config: cfg,
		HTTP:   NewHTTP(),
		Lookup: func(name string) string {
			switch name {
			case "SMOKE_WEBHOOK":
				return fakeFeishu.URL
			case "SMOKE_SECRET":
				return t.Name()
			default:
				return ""
			}
		},
	}

	if err := feishu.SendNotice(context.Background(), startView, startView.Text(), "smoke-start-1"); err != nil {
		t.Fatalf("send start notice: %v", err)
	}
	if err := feishu.SendNotice(context.Background(), endView, endView.Text(), "smoke-end-1"); err != nil {
		t.Fatalf("send end notice: %v", err)
	}
	if len(received) != 2 {
		t.Fatalf("expected 2 webhook calls, got %d", len(received))
	}
	for i, msg := range received {
		if msg["msg_type"] != "interactive" {
			t.Fatalf("msg[%d] expected interactive card, got %v", i, msg["msg_type"])
		}
		if msg["sign"] == "" || msg["timestamp"] == "" {
			t.Fatalf("msg[%d] missing webhook signature fields", i)
		}
	}
}

// TestSmoke_ScheduleEnforcementAndOverrideAutoExpiry verifies weekdays [3,5,6,7]
// enforcement plus temporary override opening and auto-expiring at until+1s.
func TestSmoke_ScheduleEnforcementAndOverrideAutoExpiry(t *testing.T) {
	c := overrideTestConfig()
	thursday := time.Date(2026, 12, 24, 21, 0, 0, 0, shanghai)
	friday := time.Date(2026, 12, 25, 21, 0, 0, 0, shanghai)
	if c.InWindow(thursday) {
		t.Fatal("Thursday must be outside weekdays [3,5,6,7]")
	}
	if !c.InWindow(friday) {
		t.Fatal("Friday 21:00 must be inside weekdays [3,5,6,7]")
	}

	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "var"), 0o700); err != nil {
		t.Fatal(err)
	}
	until := thursday.Add(2 * time.Hour)
	if _, err := SetTemporaryOverride(root, until, "smoke temporary stream", thursday); err != nil {
		t.Fatal(err)
	}
	if !c.InWindowWithOverride(root, thursday) {
		t.Fatal("active override must open Thursday window")
	}
	if c.InWindowWithOverride(root, until.Add(time.Second)) {
		t.Fatal("expired override must automatically fall back to normal schedule")
	}
}

// TestSmoke_DualRoomRoutingTranscriptIsolation verifies that room 23564349
// triggers Feishu + tRPC ASR while room 1616 sends Feishu-only with zero ASR calls.
func TestSmoke_DualRoomRoutingTranscriptIsolation(t *testing.T) {
	c := activeConfig(t)
	one := 1
	c.Detector.Polling.IntervalMinutes = nil
	c.Detector.Polling.Interval = &one
	c.Transcript = TranscriptConfig{Enabled: true, Target: defaultTranscriptTarget, TimeoutSeconds: 2}
	c.Subscription.RoomID = 1616
	c.Subscription.Rooms = []RoomSpec{
		{RoomID: 1616, Alias: "zettaranc", TranscriptEnabled: boolPtr(false)},
		{RoomID: 23564349, Alias: "史诗级韭菜", TranscriptEnabled: boolPtr(true)},
	}

	rec := &perRoomTranscriptRecorder{starts: map[int64]int{}, stops: map[int64]int{}}
	var sends atomic.Int32
	deps := Dependencies{
		Detector: testDetector(func(_ context.Context, rc Config) (Observation, error) {
			return Observation{
				RoomID: rc.Subscription.RoomID,
				Live:   true,
				Title:  "smoke dual room",
				Start:  "2027-01-01T12:00:00.000Z",
				At:     time.Now().UnixMilli(),
			}, nil
		}),
		Notifier:   testNotifier(func(context.Context, string, string) error { sends.Add(1); return nil }),
		Transcript: rec,
	}

	root := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- RunSupervised(ctx, root, c, NewHTTP(), deps) }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		rec.mu.Lock()
		ok := rec.starts[23564349] > 0
		rec.mu.Unlock()
		if ok && sends.Load() >= 2 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.starts[23564349] == 0 {
		t.Fatalf("room 23564349 must trigger ASR StartLiveJob, got starts=%v", rec.starts)
	}
	if rec.starts[1616] != 0 || rec.stops[1616] != 0 {
		t.Fatalf("room 1616 must be Feishu-only with 0 ASR calls, got starts=%v stops=%v", rec.starts, rec.stops)
	}
	if sends.Load() < 2 {
		t.Fatalf("expected Feishu notifications for both rooms, got %d", sends.Load())
	}
}

// TestSmoke_RiskHealthMetricsAndRestartStateRecovery verifies Bilibili risk
// classification, health probes, and SQLite live-session recovery across restarts.
func TestSmoke_RiskHealthMetricsAndRestartStateRecovery(t *testing.T) {
	for _, code := range []string{"-352", "-412", "412", "403", "429"} {
		if !IsBilibiliRiskCode(code) {
			t.Fatalf("expected %s to be classified as Bilibili risk code", code)
		}
	}
	if outcome, risk := classifyBiliOutcome(&RemoteError{Service: "HTTP", Code: "412"}); outcome != "risk" || risk != "412" {
		t.Fatalf("unexpected 412 classification: outcome=%q risk=%q", outcome, risk)
	}

	now := time.Now()
	healthy := Status{Running: true, State: "watching", Updated: now.UnixMilli(), Progress: now.UnixMilli()}
	if !healthy.Live(now) || !healthy.Ready(now) || !healthy.BusinessHealthy(now) {
		t.Fatalf("healthy status should pass live/ready/business probes: %+v", healthy)
	}
	degraded := healthy
	degraded.State = "retrying"
	if degraded.BusinessHealthy(now) {
		t.Fatal("retrying status must not report BusinessHealthy")
	}

	dbPath := filepath.Join(t.TempDir(), "state.db")
	s1, err := OpenStore(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	obs := Observation{
		RoomID: 23564349,
		Live:   true,
		Title:  "restart recovery smoke",
		Start:  "2027-01-01T12:00:00Z",
		At:     now.UnixMilli(),
	}
	created, err := s1.Observe(obs, false, 3600)
	if err != nil || !created {
		t.Fatalf("initial Observe: created=%v err=%v", created, err)
	}
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}

	s2, err := OpenStore(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s2.Close() }()
	sess, err := s2.ActiveLiveSession()
	if err != nil || !sess.Live || sess.RoomID != 23564349 {
		t.Fatalf("recovered active session mismatch: %+v err=%v", sess, err)
	}
	createdAgain, err := s2.Observe(obs, false, 3600)
	if err != nil || createdAgain {
		t.Fatalf("post-restart identical live observation must not duplicate notification: created=%v err=%v", createdAgain, err)
	}
}
