package monitor

import (
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func outsideWindowConfig(t *testing.T) Config {
	c := testConfig(t)
	c.Subscription.Rooms = nil
	c.Subscription.RoomIDs = nil
	c.Transcript.Enabled = false
	c.Schedule.Weekdays = []int{}
	c.Schedule.Start = "18:00"
	c.Schedule.End = "24:00"
	// Second-level cadence keeps the tail test fast; notified-live minutes of 0
	// lets NotifiedLiveSeconds fall back to the 1s polling interval.
	one := 1
	zero := 0
	c.Detector.Polling.Interval = &one
	c.Detector.Polling.IntervalMinutes = nil
	c.Detector.Polling.NotifiedLiveMinutes = &zero
	c.Detector.Mode = "polling"
	t.Setenv(c.Notification.Group.Webhook, "https://open.feishu.cn/open-apis/bot/v2/hook/fake")
	t.Setenv(c.Notification.Group.Secret, "fake")
	if c.InWindowWithOverride(t.TempDir(), time.Now()) {
		t.Fatal("test schedule must be outside the window")
	}
	return c
}

func seedLiveSession(t *testing.T, root string, room int64, start string, lastLive time.Time, notified bool) {
	t.Helper()
	db, err := OpenStore(filepath.Join(root, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	key := formatRoomKey(room, start)
	if _, err = db.Observe(Observation{RoomID: room, Live: true, Start: start, At: lastLive.UnixMilli(), Title: "seed"}, false, 30); err != nil {
		t.Fatal(err)
	}
	if _, err = db.DB.Exec("UPDATE observations SET last_live_at=? WHERE room=?", lastLive.UnixMilli(), room); err != nil {
		t.Fatal(err)
	}
	if notified {
		if _, err = db.DB.Exec("UPDATE jobs SET status='sent' WHERE key=?", key); err != nil {
			t.Fatal(err)
		}
	}
}

func formatRoomKey(room int64, start string) string { return fmtRoom(room) + ":start:" + start }

type noticeLog struct {
	mu    sync.Mutex
	views []NoticeView
	texts []string
}

func (n *noticeLog) Send(_ context.Context, text, _ string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.texts = append(n.texts, text)
	return nil
}

func (n *noticeLog) SendNotice(_ context.Context, v NoticeView, text, _ string) error {
	n.mu.Lock()
	n.views = append(n.views, v)
	n.mu.Unlock()
	return n.Send(context.Background(), text, "")
}

func (n *noticeLog) ends() []NoticeView {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []NoticeView
	for _, v := range n.views {
		if v.End {
			out = append(out, v)
		}
	}
	return out
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return cond()
}

// a) A live room keeps being polled after the window closes, detects the real
// offline time, delivers the end card outside the window, then stops polling.
func TestCrossWindowTailPollsLiveRoomUntilOfflineAndDeliversEnd(t *testing.T) {
	c := outsideWindowConfig(t)
	root := t.TempDir()
	now := time.Now()
	start := now.Add(-2 * time.Hour).UTC().Truncate(time.Second)
	startStr := start.Format("2006-01-02T15:04:05.000Z")
	seedLiveSession(t, root, 11163068, startStr, now.Add(-3*time.Minute), true)

	var probes atomic.Int32
	var offline atomic.Bool
	log := &noticeLog{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- RunWithDependencies(ctx, root, c, NewHTTP(), Dependencies{
			Detector: testDetector(func(context.Context, Config) (Observation, error) {
				probes.Add(1)
				if offline.Load() {
					return Observation{RoomID: 11163068, Live: false, Title: "seed", At: time.Now().UnixMilli()}, nil
				}
				return Observation{RoomID: 11163068, Live: true, Start: startStr, Title: "seed", At: time.Now().UnixMilli()}, nil
			}),
			Notifier: log,
		})
	}()
	if !waitFor(t, 5*time.Second, func() bool { return probes.Load() >= 1 }) {
		t.Fatal("live room was not tail-polled outside the window")
	}
	if !waitFor(t, 3*time.Second, func() bool {
		s, err := ReadStatus(root)
		return err == nil && s.CrossWindowTail && s.PollingPhase == "cross_window_tail" && !s.InWindow
	}) {
		s, _ := ReadStatus(root)
		t.Fatal("tail status not exposed", s)
	}
	// Still live: the next tail poll happens at the low notified-live cadence.
	if !waitFor(t, 15*time.Second, func() bool { return probes.Load() >= 2 }) {
		t.Fatal("tail polling did not continue while live", probes.Load())
	}
	offline.Store(true)
	if !waitFor(t, 15*time.Second, func() bool { return len(log.ends()) >= 1 }) {
		t.Fatal("end notice not delivered outside the window")
	}
	end := log.ends()[0]
	want := formatLiveDuration(time.Since(start))
	if end.Duration == "" || end.Duration != want && end.Duration != formatLiveDuration(time.Since(start)-time.Minute) {
		t.Fatalf("unexpected duration %q, want about %q", end.Duration, want)
	}
	if end.Start != start.In(shanghai).Format("2006-01-02 15:04:05") {
		t.Fatalf("start %q", end.Start)
	}
	// Offline now: tail polling must stop.
	time.Sleep(1500 * time.Millisecond)
	stopped := probes.Load()
	time.Sleep(3 * time.Second)
	if probes.Load() != stopped {
		t.Fatalf("polling continued after offline: %d -> %d", stopped, probes.Load())
	}
	s, err := ReadStatus(root)
	if err != nil || s.CrossWindowTail || s.State != "outside_window" {
		t.Fatal("expected outside_window after offline", s, err)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// b) A room that is not live is never polled outside the window.
func TestNonLiveRoomOutsideWindowDoesNotPoll(t *testing.T) {
	c := outsideWindowConfig(t)
	root := t.TempDir()
	db, err := OpenStore(filepath.Join(root, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Observe(Observation{RoomID: 11163068, Live: false, At: time.Now().UnixMilli()}, false, 30); err != nil {
		t.Fatal(err)
	}
	db.Close()
	var probes atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- RunWithDependencies(ctx, root, c, NewHTTP(), Dependencies{
			Detector: testDetector(func(context.Context, Config) (Observation, error) {
				probes.Add(1)
				return Observation{RoomID: 11163068, Live: true, Start: "x", At: time.Now().UnixMilli()}, nil
			}),
			Notifier: &noticeLog{},
		})
	}()
	if !waitFor(t, 3*time.Second, func() bool {
		s, err := ReadStatus(root)
		return err == nil && s.State == "outside_window"
	}) {
		t.Fatal("worker did not settle outside window")
	}
	time.Sleep(2 * time.Second)
	if probes.Load() != 0 {
		t.Fatal("non-live room polled outside window", probes.Load())
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// Pending notices are flushed even while outside the window.
func TestPendingNoticeDeliveredOutsideWindow(t *testing.T) {
	c := outsideWindowConfig(t)
	root := t.TempDir()
	db, err := OpenStore(filepath.Join(root, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now().Add(-time.Hour).UTC().Format("2006-01-02T15:04:05.000Z")
	n := Notice{Observation: Observation{RoomID: 11163068, Start: start, At: time.Now().UnixMilli()}, Key: "11163068:start:" + start + ":end", Kind: "end", EndedAt: time.Now().UnixMilli()}
	b, _ := json.Marshal(n)
	if _, err = db.DB.Exec("INSERT INTO jobs(key,payload,next,expires) VALUES(?,?,?,?)", n.Key, string(b), time.Now().UnixMilli(), time.Now().Add(time.Hour).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	db.Close()
	log := &noticeLog{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- RunWithDependencies(ctx, root, c, NewHTTP(), Dependencies{
			Detector: testDetector(func(context.Context, Config) (Observation, error) {
				return Observation{RoomID: 11163068, At: time.Now().UnixMilli()}, nil
			}),
			Notifier: log,
		})
	}()
	if !waitFor(t, 5*time.Second, func() bool { return len(log.ends()) == 1 }) {
		t.Fatal("pending end notice not delivered outside window")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// c) Offline detected long after the last confirmed-live observation must not
// render a fabricated duration.
func TestDelayedOfflineDetectionShowsHonestDuration(t *testing.T) {
	root := t.TempDir()
	db, err := OpenStore(filepath.Join(root, "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	start := time.Date(2026, 12, 24, 21, 40, 44, 0, shanghai)
	lastLive := time.Date(2026, 12, 24, 23, 55, 0, 0, shanghai)
	detected := time.Date(2026, 12, 25, 18, 0, 0, 0, shanghai)
	startStr := start.UTC().Format("2006-01-02T15:04:05.000Z")
	if _, err = db.Observe(Observation{RoomID: 1, Live: true, Start: startStr, At: lastLive.UnixMilli(), NotifyEnd: true}, false, 30); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Observe(Observation{RoomID: 1, Live: false, At: detected.UnixMilli(), NotifyEnd: true, StaleAfterMs: (30 * time.Minute).Milliseconds()}, true, 30); err != nil {
		t.Fatal(err)
	}
	var payload string
	if err = db.DB.QueryRow("SELECT payload FROM jobs WHERE key LIKE '%:end'").Scan(&payload); err != nil {
		t.Fatal(err)
	}
	var n Notice
	if json.Unmarshal([]byte(payload), &n) != nil || !n.EndDelayed || n.LastLiveAt != lastLive.UnixMilli() {
		t.Fatalf("end notice not marked delayed: %s", payload)
	}
	v := BuildNoticeView(n, 1616, "zettaranc")
	want := "未知（监控曾中断，最后确认在线 2026-12-24 23:55:00）"
	if v.Duration != want {
		t.Fatalf("duration %q", v.Duration)
	}
	if text := v.Text(); !contains(text, "直播时长："+want) || contains(text, "20 小时") {
		t.Fatalf("text %q", text)
	}
	card, _ := json.Marshal(v.Card())
	if !contains(string(card), "最后确认在线 2026-12-24 23:55:00") || contains(string(card), "20 小时") {
		t.Fatalf("card %s", card)
	}
}

func contains(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && func() bool {
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
		return false
	}())
}

// Normal detection keeps the exact EndedAt-Start duration, and legacy rows
// without last_live_at still open and migrate.
func TestTimelyOfflineKeepsExactDurationAndLegacySchemaMigrates(t *testing.T) {
	file := filepath.Join(t.TempDir(), "legacy.sqlite")
	raw, err := sql.Open("sqlite", file)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = raw.Exec(`CREATE TABLE observations(room INTEGER PRIMARY KEY,live INTEGER NOT NULL,start TEXT,key TEXT);
INSERT INTO observations VALUES(1,1,'2026-12-24T13:40:44.000Z','1:start:2026-12-24T13:40:44.000Z');`); err != nil {
		t.Fatal(err)
	}
	raw.Close()
	db, err := OpenStore(file)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ls, err := db.ActiveLiveSession()
	if err != nil || !ls.Live || ls.LastLiveAt != 0 {
		t.Fatal(ls, err)
	}
	start, _ := time.Parse(time.RFC3339, ls.Start)
	end := start.Add(2*time.Hour + 5*time.Minute)
	if _, err = db.Observe(Observation{RoomID: 1, Live: false, At: end.UnixMilli(), NotifyEnd: true, StaleAfterMs: (30 * time.Minute).Milliseconds()}, false, 30); err != nil {
		t.Fatal(err)
	}
	var payload string
	if err = db.DB.QueryRow("SELECT payload FROM jobs WHERE key LIKE '%:end'").Scan(&payload); err != nil {
		t.Fatal(err)
	}
	var n Notice
	_ = json.Unmarshal([]byte(payload), &n)
	// Legacy row: falls back to start, 2h05 > 30m so it is honestly marked delayed.
	if !n.EndDelayed {
		t.Fatal("legacy long gap should be delayed")
	}

	db2, err := OpenStore(filepath.Join(t.TempDir(), "fresh.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	live := Observation{RoomID: 2, Live: true, Start: start.UTC().Format("2006-01-02T15:04:05.000Z"), At: start.UnixMilli(), NotifyEnd: true}
	if _, err = db2.Observe(live, false, 30); err != nil {
		t.Fatal(err)
	}
	live.At = end.Add(-4 * time.Minute).UnixMilli()
	if _, err = db2.Observe(live, false, 30); err != nil {
		t.Fatal(err)
	}
	if _, err = db2.Observe(Observation{RoomID: 2, Live: false, At: end.UnixMilli(), NotifyEnd: true, StaleAfterMs: (30 * time.Minute).Milliseconds()}, false, 30); err != nil {
		t.Fatal(err)
	}
	if err = db2.DB.QueryRow("SELECT payload FROM jobs WHERE key LIKE '%:end'").Scan(&payload); err != nil {
		t.Fatal(err)
	}
	n = Notice{}
	_ = json.Unmarshal([]byte(payload), &n)
	if n.EndDelayed {
		t.Fatal("timely detection marked delayed")
	}
	if v := BuildNoticeView(n, 2, ""); v.Duration != "2 小时 5 分钟" {
		t.Fatalf("duration %q", v.Duration)
	}
}

func TestCrossWindowTailCapAndNewSessionGuard(t *testing.T) {
	db, err := OpenStore(filepath.Join(t.TempDir(), "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Now()
	old := now.Add(-19 * time.Hour).UTC().Format("2006-01-02T15:04:05.000Z")
	if _, err = db.Observe(Observation{RoomID: 1, Live: true, Start: old, At: now.UnixMilli()}, false, 30); err != nil {
		t.Fatal(err)
	}
	if tail, _, err := crossWindowTail(db, now); err != nil || tail {
		t.Fatal("cap exceeded session must not tail", tail, err)
	}
	recent := now.Add(-time.Hour).UTC().Format("2006-01-02T15:04:05.000Z")
	if _, err = db.Observe(Observation{RoomID: 1, Live: true, Start: recent, At: now.UnixMilli()}, false, 30); err != nil {
		t.Fatal(err)
	}
	if tail, _, err := crossWindowTail(db, now); err != nil || !tail {
		t.Fatal("recent live session should tail", tail, err)
	}
	o, record, err := tailObservation(db, Observation{RoomID: 1, Live: true, Start: now.UTC().Format("2006-01-02T15:04:05.000Z")})
	if err != nil || !record || o.Live {
		t.Fatal("new session outside window must close the tracked one", o, record, err)
	}
}

func TestStaleOfflineGapThreshold(t *testing.T) {
	var c Config
	if got := staleOfflineGap(c); got != 30*time.Minute {
		t.Fatal(got)
	}
	m := 15
	c.Detector.Polling.NotifiedLiveMinutes = &m
	if got := staleOfflineGap(c); got != 45*time.Minute {
		t.Fatal(got)
	}
}
