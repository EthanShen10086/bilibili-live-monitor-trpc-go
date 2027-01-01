package monitor

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type sliRecorder struct {
	mu            sync.Mutex
	notifications map[string]int
	rpcDispatches map[string]int
	polls         map[string]int
	blindSpots    []time.Duration
	feishuReqs    map[string]int
}

func newSLIRecorder() *sliRecorder {
	return &sliRecorder{
		notifications: map[string]int{},
		rpcDispatches: map[string]int{},
		polls:         map[string]int{},
		feishuReqs:    map[string]int{},
	}
}

func (r *sliRecorder) Begin(ctx context.Context, _ string) (context.Context, func(error)) {
	return ctx, func(error) {}
}
func (r *sliRecorder) Report(Status)                               {}
func (r *sliRecorder) RecordPollDuration(time.Duration)            {}
func (r *sliRecorder) RecordPublishToPush(string, time.Duration)   {}
func (r *sliRecorder) RecordBiliAPI(string, string, time.Duration) {}
func (r *sliRecorder) RecordBiliRisk(string, string)               {}
func (r *sliRecorder) SetBiliRiskBackoff(time.Duration)            {}
func (r *sliRecorder) RecordFeishuRequest(outcome string, _ time.Duration) {
	r.mu.Lock()
	r.feishuReqs[outcome]++
	r.mu.Unlock()
}

func (r *sliRecorder) RecordNotification(status string) {
	r.mu.Lock()
	r.notifications[status]++
	r.mu.Unlock()
}

func (r *sliRecorder) RecordRPCDispatch(action, status string) {
	r.mu.Lock()
	r.rpcDispatches[action+"|"+status]++
	r.mu.Unlock()
}

func (r *sliRecorder) RecordPollOutcome(outcome string) {
	r.mu.Lock()
	r.polls[outcome]++
	r.mu.Unlock()
}

func (r *sliRecorder) SetBlindSpotSeconds(d time.Duration) {
	r.mu.Lock()
	r.blindSpots = append(r.blindSpots, d)
	r.mu.Unlock()
}

// --- API / Contract Tests ---

func TestContract_BilibiliParseRoomBoundaries(t *testing.T) {
	now := time.Date(2026, 12, 23, 20, 0, 0, 0, shanghai)
	cases := []struct {
		name     string
		body     string
		wantErr  bool
		wantCode string
		wantLive bool
		wantRoom int64
	}{
		{name: "empty body", body: "", wantErr: true, wantCode: "schema_changed"},
		{name: "null json", body: "null", wantErr: true, wantCode: "schema_changed"},
		{name: "malformed json", body: "{not-json", wantErr: true, wantCode: "schema_changed"},
		{name: "missing code", body: `{"data":{"room_id":23564349}}`, wantErr: true, wantCode: "schema_changed"},
		{name: "risk code -352", body: `{"code":-352,"message":"risk"}`, wantErr: true, wantCode: "-352"},
		{name: "risk code -412", body: `{"code":-412,"message":"blocked"}`, wantErr: true, wantCode: "-412"},
		{name: "missing live_status", body: `{"code":0,"data":{"room_id":23564349,"title":"hi"}}`, wantErr: true, wantCode: "schema_changed"},
		{name: "valid live with string time", body: `{"code":0,"data":{"room_id":23564349,"live_status":1,"title":"港股复盘","live_time":"2026-12-23 20:00:00"}}`, wantLive: true, wantRoom: 23564349},
		{name: "wrong room mismatch", body: `{"code":0,"data":{"room_id":1616,"live_status":0,"title":"下播了","live_time":0}}`, wantErr: true, wantCode: "wrong_room"},
		{name: "valid offline", body: `{"code":0,"data":{"room_id":23564349,"live_status":0,"title":"下播了","live_time":0}}`, wantLive: false, wantRoom: 23564349},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			obs, err := ParseRoom([]byte(tc.body), 23564349, now)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got obs=%+v", obs)
				}
				var re *RemoteError
				if !errors.As(err, &re) || re.Code != tc.wantCode {
					t.Fatalf("expected RemoteError code=%s, got %v", tc.wantCode, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if obs.Live != tc.wantLive || obs.RoomID != tc.wantRoom {
				t.Fatalf("got live=%v room=%d, want live=%v room=%d", obs.Live, obs.RoomID, tc.wantLive, tc.wantRoom)
			}
		})
	}
}

func TestContract_FeishuCardAndHMACSignature(t *testing.T) {
	stamp := "1766491200"
	secret := "dummy-signing-secret"
	got := FeishuSign(stamp, secret)
	mac := hmac.New(sha256.New, []byte(stamp+"\n"+secret))
	want := base64.StdEncoding.EncodeToString(mac.Sum(nil))
	if got != want {
		t.Fatalf("FeishuSign mismatch: got %q want %q", got, want)
	}

	now := time.Date(2026, 12, 23, 20, 5, 0, 0, shanghai)
	startNotice := Notice{
		Observation: Observation{
			RoomID: 23564349, Live: true, Title: "测试 <script> *bold* _it_", Start: now.UTC().Format(time.RFC3339),
			At: now.UnixMilli(), DisplayName: "史诗级韭菜", Area: "财经",
		},
		Key: "23564349:start:1",
	}
	card := BuildNoticeView(startNotice, 23564349, "史诗级韭菜").Card()
	raw, err := json.Marshal(card)
	if err != nil {
		t.Fatalf("marshal card: %v", err)
	}
	s := string(raw)
	if !strings.Contains(s, "https://live.bilibili.com/23564349") {
		t.Fatalf("card missing live room link: %s", s)
	}
	if strings.Contains(s, "<script>") {
		t.Fatalf("card failed to escape lark markdown: %s", s)
	}

	endNotice := startNotice
	endNotice.Kind = "end"
	endNotice.EndedAt = now.Add(45 * time.Minute).UnixMilli()
	endCard := BuildNoticeView(endNotice, 23564349, "史诗级韭菜").Card()
	if endCard["header"] == nil || endCard["elements"] == nil {
		t.Fatalf("end card missing header/elements: %+v", endCard)
	}
}

// --- Corner & Edge Case Tests ---

func TestEdge_RapidLiveStartStopFlappingAndDuplicateStart(t *testing.T) {
	db, err := OpenStore(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = db.Close() }()

	base := time.Date(2026, 12, 23, 20, 0, 0, 0, shanghai)
	added, err := db.Observe(Observation{RoomID: 23564349, Live: true, Title: "开播1", Start: base.UTC().Format(time.RFC3339), At: base.UnixMilli(), NotifyEnd: true}, false, 3600)
	if err != nil || !added {
		t.Fatalf("first start: added=%v err=%v", added, err)
	}
	added, err = db.Observe(Observation{RoomID: 23564349, Live: true, Title: "开播1", Start: base.UTC().Format(time.RFC3339), At: base.Add(10 * time.Second).UnixMilli(), NotifyEnd: true}, false, 3600)
	if err != nil || added {
		t.Fatalf("duplicate start should not enqueue: added=%v err=%v", added, err)
	}
	added, err = db.Observe(Observation{RoomID: 23564349, Live: false, Title: "开播1", At: base.Add(20 * time.Second).UnixMilli(), NotifyEnd: true}, false, 3600)
	if err != nil || !added {
		t.Fatalf("stop should enqueue end notice: added=%v err=%v", added, err)
	}
	nextStart := base.Add(40 * time.Second)
	added, err = db.Observe(Observation{RoomID: 23564349, Live: true, Title: "开播2", Start: nextStart.UTC().Format(time.RFC3339), At: nextStart.UnixMilli(), NotifyEnd: true}, false, 3600)
	if err != nil || !added {
		t.Fatalf("second start after flap should enqueue: added=%v err=%v", added, err)
	}
	counts, err := db.Counts()
	if err != nil {
		t.Fatalf("counts: %v", err)
	}
	if counts["pending"] != 3 {
		t.Fatalf("expected 3 pending notices (start1, end1, start2), got %+v", counts)
	}
}

func TestEdge_MidnightWeekdayScheduleRolloverAndOverrideExpiry(t *testing.T) {
	root := t.TempDir()
	var c Config
	c.Schedule.Timezone = "Asia/Shanghai"
	c.Schedule.Weekdays = []int{3, 5, 6, 7}
	c.Schedule.Start = "00:00"
	c.Schedule.End = "23:59"

	tueEnd := time.Date(2026, 12, 22, 23, 59, 59, 0, shanghai)
	wedStart := time.Date(2026, 12, 23, 0, 0, 0, 0, shanghai)
	sunEnd := time.Date(2026, 12, 27, 23, 58, 59, 0, shanghai)
	monStart := time.Date(2026, 12, 28, 0, 0, 0, 0, shanghai)

	if c.InWindowWithOverride(root, tueEnd) {
		t.Fatalf("expected Tuesday 23:59:59 outside window")
	}
	if !c.InWindowWithOverride(root, wedStart) {
		t.Fatalf("expected Wednesday 00:00:00 inside window")
	}
	if !c.InWindowWithOverride(root, sunEnd) {
		t.Fatalf("expected Sunday 23:59:00 inside window")
	}
	if c.InWindowWithOverride(root, monStart) {
		t.Fatalf("expected Monday 00:00:00 outside window")
	}

	ov := TemporaryOverride{
		Until:     monStart.Add(30 * time.Minute).Format(time.RFC3339),
		Reason:    "special stream",
		CreatedAt: monStart.Format(time.RFC3339),
	}
	if err := AtomicJSON(filepath.Join(root, TemporaryOverrideFile), ov); err != nil {
		t.Fatalf("write override: %v", err)
	}
	if !c.InWindowWithOverride(root, monStart.Add(10*time.Minute)) {
		t.Fatalf("expected override active on Monday +10m")
	}
	if c.InWindowWithOverride(root, monStart.Add(31*time.Minute)) {
		t.Fatalf("expected override auto-expired on Monday +31m")
	}
}

func TestEdge_FeishuNonBlockingRetryAndSLIMetrics(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		switch n {
		case 1:
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"code":429}`))
		case 2:
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"code":500}`))
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"code":0}`))
		}
	}))
	defer srv.Close()

	rec := newSLIRecorder()
	h := NewHTTP()
	h.observer = rec
	var cfg Config
	cfg.Notification.Mode = "feishu_group"
	cfg.Notification.Group.Webhook = "HOOK_URL"
	cfg.Notification.Group.Secret = "HOOK_SECRET"
	f := &Feishu{
		Config: cfg,
		HTTP:   h,
		Lookup: func(name string) string {
			if name == "HOOK_URL" {
				return srv.URL
			}
			return "dummy-secret"
		},
	}

	root := t.TempDir()
	db, err := OpenStore(filepath.Join(root, "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = db.Close() }()

	now := time.Date(2026, 12, 23, 20, 0, 0, 0, shanghai)
	_, err = db.Observe(Observation{RoomID: 23564349, Live: true, Title: "重试测试", Start: now.UTC().Format(time.RFC3339), At: now.UnixMilli()}, false, 3600)
	if err != nil {
		t.Fatalf("observe: %v", err)
	}
	job, err := db.Due(now)
	if err != nil || job == nil {
		t.Fatalf("due: job=%v err=%v", job, err)
	}

	wl := &workerLoop{
		root: root, c: cfg, db: db,
		deps: Dependencies{Clock: realClock{}, Observer: rec, Notifier: f},
	}
	err1 := f.Send(context.Background(), "hello", job.Key)
	if err1 == nil || !Retryable(err1) {
		t.Fatalf("expected retryable 429 error, got %v", err1)
	}
	if err := wl.finishDelivery(deliveryResult{job: job, err: err1}); err != nil {
		t.Fatalf("finishDelivery 1: %v", err)
	}
	err2 := f.Send(context.Background(), "hello", job.Key)
	if err2 == nil || !Retryable(err2) {
		t.Fatalf("expected retryable 500 error, got %v", err2)
	}
	if err := wl.finishDelivery(deliveryResult{job: job, err: err2}); err != nil {
		t.Fatalf("finishDelivery 2: %v", err)
	}
	if err3 := f.Send(context.Background(), "hello", job.Key); err3 != nil {
		t.Fatalf("expected 200 ok on 3rd attempt, got %v", err3)
	}
	if err := wl.finishDelivery(deliveryResult{job: job, err: nil}); err != nil {
		t.Fatalf("finishDelivery 3: %v", err)
	}

	if rec.notifications["retry"] != 2 || rec.notifications["ok"] != 1 {
		t.Fatalf("unexpected notification SLI counts: %+v", rec.notifications)
	}
	counts, _ := db.Counts()
	if counts["sent"] != 1 || counts["pending"] != 0 {
		t.Fatalf("expected job committed as sent, got %+v", counts)
	}
}

type flakyTranscriptClient struct {
	failTimes int32
	calls     atomic.Int32
}

func (f *flakyTranscriptClient) StartLiveJob(_ context.Context, _ Observation) error {
	if f.calls.Add(1) <= f.failTimes {
		return errors.New("rpc transient unavailable")
	}
	return nil
}

func (f *flakyTranscriptClient) StopLiveJob(_ context.Context, _ int64) error {
	return errors.New("rpc stop permanently down")
}

func TestEdge_TranscriptRPCRetryFallbackAndQueueFullDrop(t *testing.T) {
	rec := newSLIRecorder()
	flaky := &flakyTranscriptClient{failTimes: 1}
	d := startTranscriptDispatcher(context.Background(), Config{Transcript: TranscriptConfig{TimeoutSeconds: 2}}, flaky)
	d.observer = rec
	d.maxRetries = 2
	d.retryBackoff = 5 * time.Millisecond
	defer d.Close()

	d.Observe(Observation{RoomID: 23564349, Live: true, Title: "Live", Start: "2026-12-23T12:00:00Z"})
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		rec.mu.Lock()
		ok := rec.rpcDispatches["start|ok"]
		rec.mu.Unlock()
		if ok == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	d.Observe(Observation{RoomID: 23564349, Live: false})
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		rec.mu.Lock()
		failed := rec.rpcDispatches["stop|failed"]
		rec.mu.Unlock()
		if failed == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	rec.mu.Lock()
	gotRetry := rec.rpcDispatches["start|retry"]
	gotOK := rec.rpcDispatches["start|ok"]
	gotStopFailed := rec.rpcDispatches["stop|failed"]
	rec.mu.Unlock()
	if gotRetry != 1 || gotOK != 1 || gotStopFailed != 1 {
		t.Fatalf("unexpected RPC SLI counts: retry=%d ok=%d stop_failed=%d", gotRetry, gotOK, gotStopFailed)
	}

	rec2 := newSLIRecorder()
	d2 := &transcriptDispatcher{
		observer: rec2,
		events:   make(chan transcriptEvent, 1),
	}
	d2.enqueue(transcriptEvent{start: true, obs: Observation{RoomID: 1}})
	d2.enqueue(transcriptEvent{start: true, obs: Observation{RoomID: 2}})
	if rec2.rpcDispatches["start|dropped"] != 1 {
		t.Fatalf("expected 1 dropped RPC event when queue full, got %+v", rec2.rpcDispatches)
	}
}

type stubDetector struct {
	errs []error
	idx  int
}

func (s *stubDetector) Probe(_ context.Context, _ Config) (Observation, error) {
	if s.idx < len(s.errs) {
		err := s.errs[s.idx]
		s.idx++
		if err != nil {
			return Observation{}, err
		}
	}
	return Observation{RoomID: 23564349, Live: false, At: time.Now().UnixMilli()}, nil
}

func TestEdge_BlindSpotDurationTracksConsecutivePollFailures(t *testing.T) {
	root := t.TempDir()
	db, err := OpenStore(filepath.Join(root, "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = db.Close() }()

	rec := newSLIRecorder()
	det := &stubDetector{errs: []error{
		&RemoteError{Service: "HTTP", Code: "412", Retry: true},
		&RemoteError{Service: "HTTP", Code: "network_or_timeout", Retry: true},
		nil,
	}}
	base := time.Date(2026, 12, 23, 20, 0, 0, 0, shanghai)
	var cfg Config
	cfg.Subscription.RoomID = 23564349
	cfg.Detector.Mode = "polling"
	cfg.Schedule.Timezone = "Asia/Shanghai"
	cfg.Schedule.Weekdays = []int{3, 5, 6, 7}
	cfg.Schedule.Start = "00:00"
	cfg.Schedule.End = "23:59"
	wl := &workerLoop{
		root:            root,
		c:               cfg,
		db:              db,
		deps:            Dependencies{Clock: realClock{}, Observer: rec, Detector: det},
		currentInterval: 10,
	}

	_ = wl.pollOnce(context.Background(), base, false)
	wl.next = time.Time{}
	_ = wl.pollOnce(context.Background(), base.Add(45*time.Second), false)
	wl.next = time.Time{}
	_ = wl.pollOnce(context.Background(), base.Add(60*time.Second), false)

	if rec.polls["risk"] != 1 || rec.polls["timeout"] != 1 || rec.polls["ok"] != 1 {
		t.Fatalf("unexpected poll outcome counts: %+v", rec.polls)
	}
	if len(rec.blindSpots) != 3 || rec.blindSpots[1] != 45*time.Second || rec.blindSpots[2] != 0 {
		t.Fatalf("unexpected blindSpot progression: %+v", rec.blindSpots)
	}
}

func TestEdge_SQLiteCrashRecoveryReopenDeliversPending(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "crash.db")
	db1, err := OpenStore(dbPath)
	if err != nil {
		t.Fatalf("open db1: %v", err)
	}
	now := time.Date(2026, 12, 23, 20, 0, 0, 0, shanghai)
	added, err := db1.Observe(Observation{RoomID: 23564349, Live: true, Title: "崩溃恢复", Start: now.UTC().Format(time.RFC3339), At: now.UnixMilli()}, false, 3600)
	if err != nil || !added {
		t.Fatalf("observe: added=%v err=%v", added, err)
	}
	_ = db1.Close()

	db2, err := OpenStore(dbPath)
	if err != nil {
		t.Fatalf("reopen db2: %v", err)
	}
	defer func() { _ = db2.Close() }()
	job, err := db2.Due(now.Add(time.Second))
	if err != nil || job == nil {
		t.Fatalf("expected pending job recovered after reopen, got job=%v err=%v", job, err)
	}
}

// --- Security Tests ---

func TestSecurity_SecretRedactionInLogsAndErrors(t *testing.T) {
	hookID := strings.Repeat("a", 8) + "-" + strings.Repeat("b", 4) + "-" + strings.Repeat("c", 4) + "-" + strings.Repeat("d", 4) + "-" + strings.Repeat("e", 12)
	sessVal := "dummy_" + strings.Repeat("s", 12)
	appSec := "dummy_" + strings.Repeat("p", 10)
	apiTok := "dummy_" + strings.Repeat("t", 12)
	raw := "webhook=https://open.feishu.cn/open-apis/bot/v2/hook/" + hookID + " SESSDATA=" + sessVal + " FEISHU_APP_SECRET=" + appSec + " TRANSCRIPT_API_TOKEN=" + apiTok
	redacted := RedactSecrets(raw)
	for _, leaked := range []string{hookID, sessVal, appSec, apiTok} {
		if strings.Contains(redacted, leaked) {
			t.Fatalf("secret leaked after RedactSecrets: %q in %q", leaked, redacted)
		}
	}
}

// --- Bounded Performance Benchmarks (fast, memory-safe) ---

func BenchmarkParseRoomStatus(b *testing.B) {
	payload := []byte(`{"code":0,"data":{"room_id":23564349,"short_id":0,"live_status":1,"title":"港股与宏观复盘","live_time":"2026-12-23 20:00:00","uname":"史诗级韭菜","area_name":"财经","parent_area_name":"知识"}}`)
	now := time.Date(2026, 12, 23, 20, 1, 0, 0, shanghai)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := ParseRoom(payload, 23564349, now); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkScheduleEvaluation(b *testing.B) {
	var c Config
	c.Schedule.Timezone = "Asia/Shanghai"
	c.Schedule.Weekdays = []int{3, 5, 6, 7}
	c.Schedule.Start = "19:30"
	c.Schedule.End = "23:59"
	now := time.Date(2026, 12, 23, 20, 15, 0, 0, shanghai)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = c.InWindow(now)
	}
}

func BenchmarkFeishuCardRendering(b *testing.B) {
	now := time.Date(2026, 12, 23, 20, 5, 0, 0, shanghai)
	n := Notice{
		Observation: Observation{
			RoomID: 23564349, Live: true, Title: "港股通红利与美联储政策复盘",
			Start: now.UTC().Format(time.RFC3339), At: now.UnixMilli(), DisplayName: "史诗级韭菜", Area: "财经",
		},
		Key: "23564349:bench:1",
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = BuildNoticeView(n, 23564349, "史诗级韭菜").Card()
	}
}
