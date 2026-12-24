package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "config.yaml"), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return root
}

func baseYAML(extra string) string {
	return "subscription:\n  room_id: 1616\n" + extra + "detector:\n  mode: polling\n  polling:\n    interval_minutes: 1\n    timeout_seconds: 5\n" +
		"schedule:\n  timezone: Asia/Shanghai\n  weekdays: [1, 2, 3, 4, 5, 6, 7]\n  start: '00:00'\n  end: '24:00'\n" +
		"notification:\n  mode: feishu_group\n  pending_ttl_minutes: 30\n  group:\n    webhook_env: FEISHU_WEBHOOK\n    secret_env: FEISHU_WEBHOOK_SECRET\n" +
		"deployment:\n  active: local\n  local:\n    confirm_each_boot: false\n"
}

func TestLegacySingleRoomConfigStaysBackwardCompatible(t *testing.T) {
	root := writeConfig(t, baseYAML(""))
	c, err := Load(root)
	if err != nil {
		t.Fatal(err)
	}
	rooms := c.Rooms()
	if len(rooms) != 1 || rooms[0].RoomID != 1616 || c.Subscription.RoomID != 1616 {
		t.Fatalf("legacy room_id not preserved: %+v", rooms)
	}
	if !c.CardNotifications() || !c.LiveEndEnabled() {
		t.Fatal("expected card format and live-end notices by default")
	}
	// Legacy start text is unchanged.
	n := Notice{Observation: Observation{RoomID: 11163068, Title: "hello", At: 0}, Key: "k"}
	if got := noticeText(n, c, nil); got != FormatNotice(n, 1616) {
		t.Fatalf("legacy text changed: %q", got)
	}
}

func TestMultiRoomConfigParsingAndAliases(t *testing.T) {
	root := writeConfig(t, baseYAML("  rooms:\n    - room_id: 2222\n      alias: 二号主播\n    - 3333\n    - room_id: 1616\n      label: 主房间\n  room_ids: [4444, 2222]\n"))
	c, err := Load(root)
	if err != nil {
		t.Fatal(err)
	}
	rooms := c.Rooms()
	want := []RoomSpec{{RoomID: 1616, Alias: "主房间"}, {RoomID: 2222, Alias: "二号主播"}, {RoomID: 3333}, {RoomID: 4444}}
	if len(rooms) != len(want) {
		t.Fatalf("rooms = %+v", rooms)
	}
	for i := range want {
		if rooms[i].RoomID != want[i].RoomID || rooms[i].Name() != want[i].Name() {
			t.Fatalf("room %d = %+v want %+v", i, rooms[i], want[i])
		}
	}
	// rooms-only configuration without legacy room_id.
	root = writeConfig(t, strings.Replace(baseYAML("  rooms: [5555, 6666]\n"), "  room_id: 1616\n", "", 1))
	c, err = Load(root)
	if err != nil {
		t.Fatal(err)
	}
	if rooms = c.Rooms(); len(rooms) != 2 || rooms[0].RoomID != 5555 {
		t.Fatalf("rooms-only = %+v", rooms)
	}
	// Environment list is appended.
	t.Setenv(roomIDsEnvName, "7777, 8888")
	root = writeConfig(t, baseYAML(""))
	if c, err = Load(root); err != nil {
		t.Fatal(err)
	}
	if rooms = c.Rooms(); len(rooms) != 3 || rooms[2].RoomID != 8888 {
		t.Fatalf("env rooms = %+v", rooms)
	}
}

func TestConfigValidationErrorsAreClear(t *testing.T) {
	cases := map[string]string{
		baseYAML("  rooms: [0]\n"):   "invalid room_id",
		baseYAML("  rooms: [-5]\n"):  "invalid room_id",
		baseYAML("  rooms: [abc]\n"): "invalid YAML",
		baseYAML("  rooms:\n    - room_id: 2\n      alias: " + strings.Repeat("长", 65) + "\n"):       "alias",
		strings.Replace(baseYAML(""), "  room_id: 1616\n", "", 1):                                    "invalid room_id",
		strings.Replace(baseYAML(""), "mode: feishu_group", "mode: feishu_group\n  format: html", 1): "notification.format",
		strings.Replace(baseYAML("  rooms: [22]\n"), "mode: polling", "mode: official", 1):           "multi-room",
	}
	for body, want := range cases {
		_, err := Load(writeConfig(t, body))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("want error containing %q, got %v for\n%s", want, err, body)
		}
	}
	t.Setenv(roomIDsEnvName, "12,xx")
	if _, err := Load(writeConfig(t, baseYAML(""))); err == nil || !strings.Contains(err.Error(), roomIDsEnvName) {
		t.Fatalf("bad env accepted: %v", err)
	}
}

func TestStartupSummaryHasNoSecrets(t *testing.T) {
	t.Setenv("FEISHU_WEBHOOK", "https://open.feishu.cn/open-apis/bot/v2/" + "hook/super-secret-hook")
	t.Setenv("FEISHU_WEBHOOK_SECRET", "super-secret-sign")
	c, err := Load(writeConfig(t, baseYAML("  rooms:\n    - room_id: 2222\n      alias: 二号\n")))
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(c.StartupSummary())
	s := string(b)
	if strings.Contains(s, "secret") || strings.Contains(s, "hook") {
		t.Fatalf("summary leaked secret: %s", s)
	}
	for _, want := range []string{"\"rooms_monitored\":2", "\"notification_format\":\"card\"", "\"poll_interval_seconds\":60", "二号"} {
		if !strings.Contains(s, want) {
			t.Fatalf("summary missing %s: %s", want, s)
		}
	}
}

func TestRichFeishuCardPayload(t *testing.T) {
	start := Notice{Observation: Observation{RoomID: 11163068, Live: true, Title: "今晚 *冲* <榜>", Start: "2026-10-04T12:00:00.000Z", At: time.Date(2026, 10, 4, 12, 1, 0, 0, time.UTC).UnixMilli(), DisplayName: "zettaranc", Area: "教育学习", ParentArea: "知识"}}
	v := BuildNoticeView(start, 1616, "")
	if v.Template != "green" || v.Header != "🔴 zettaranc 开播了" || v.Area != "知识 · 教育学习" {
		t.Fatalf("start view = %+v", v)
	}
	b, _ := json.Marshal(v.Card())
	s := string(b)
	for _, want := range []string{"\"template\":\"green\"", "前往直播间", "https://live.bilibili.com/1616", "1616（真实 ID 11163068）", "今晚 \\u0026#42;冲", "分区"} {
		if !strings.Contains(s, want) {
			t.Fatalf("card missing %s: %s", want, s)
		}
	}
	alias := BuildNoticeView(start, 1616, "泽塔")
	if alias.Streamer != "泽塔" {
		t.Fatalf("alias not used: %+v", alias)
	}
	end := start
	end.Kind = "end"
	end.Live = false
	end.EndedAt = time.Date(2026, 10, 4, 14, 30, 0, 0, time.UTC).UnixMilli()
	ev := BuildNoticeView(end, 1616, "")
	if ev.Template != "grey" || ev.Duration != "2 小时 30 分钟" || !strings.HasSuffix(ev.Header, "下播了") {
		t.Fatalf("end view = %+v", ev)
	}
	b, _ = json.Marshal(ev.Card())
	if !strings.Contains(string(b), "直播时长") || !strings.Contains(string(b), "2 小时 30 分钟") {
		t.Fatalf("end card = %s", b)
	}
	if txt := ev.Text(); !strings.Contains(txt, "下播了") || !strings.Contains(txt, "直播时长：2 小时 30 分钟") {
		t.Fatalf("end text = %s", txt)
	}
	if formatLiveDuration(45*time.Minute) != "45 分钟" || formatLiveDuration(2*time.Hour) != "2 小时" {
		t.Fatal("duration format")
	}
}

func TestFeishuSendsInteractiveCardOrText(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		bodies = append(bodies, body)
		mu.Unlock()
		_, _ = w.Write([]byte("{\"code\":0}"))
	}))
	defer server.Close()
	var c Config
	c.Notification.Mode = "feishu_group"
	c.Notification.Group.Webhook = "CARD_HOOK"
	c.Notification.Group.Secret = "CARD_SECRET"
	lookup := func(name string) string {
		if name == "CARD_HOOK" {
			return server.URL
		}
		return "sign"
	}
	n := Notice{Observation: Observation{RoomID: 1616, Live: true, Title: "t", At: 1}}
	v := BuildNoticeView(n, 1616, "")
	f := &Feishu{Config: c, HTTP: NewHTTP(), Lookup: lookup}
	if err := f.SendNotice(context.Background(), v, "plain", "k1"); err != nil {
		t.Fatal(err)
	}
	c.Notification.Format = "text"
	f = &Feishu{Config: c, HTTP: NewHTTP(), Lookup: lookup}
	if err := f.SendNotice(context.Background(), v, "plain", "k2"); err != nil {
		t.Fatal(err)
	}
	c.Notification.Format = ""
	c.Notification.Mode = "feishu_private"
	c.Notification.Private.IDType = "open_id"
	if len(bodies) != 2 {
		t.Fatalf("bodies = %d", len(bodies))
	}
	if bodies[0]["msg_type"] != "interactive" || bodies[0]["card"] == nil || bodies[0]["sign"] == "" {
		t.Fatalf("group card = %v", bodies[0])
	}
	if bodies[1]["msg_type"] != "text" {
		t.Fatalf("text fallback = %v", bodies[1])
	}
	// Private app mode wraps the card JSON as the message content.
	var privateBody map[string]any
	private := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&privateBody)
		_, _ = w.Write([]byte(`{"code":0}`))
	}))
	defer private.Close()
	h := mockHTTP(func(r *http.Request) (*http.Response, error) {
		req, _ := http.NewRequest(r.Method, private.URL, r.Body)
		req.Header = r.Header
		return http.DefaultTransport.RoundTrip(req)
	})
	f = &Feishu{Config: c, HTTP: h, Lookup: lookup, token: "tok", expires: time.Now().Add(time.Hour)}
	if err := f.SendNotice(context.Background(), v, "plain", "k3"); err != nil {
		t.Fatal(err)
	}
	content, _ := privateBody["content"].(string)
	if privateBody["msg_type"] != "interactive" || !strings.Contains(content, "前往直播间") {
		t.Fatalf("private card = %v", privateBody)
	}
}

func TestLiveEndNoticeEnqueuedOncePerSession(t *testing.T) {
	s := store(t)
	live := Observation{RoomID: 1, Live: true, Start: "2026-10-04T12:00:00.000Z", At: 1000, NotifyEnd: true}
	if added, err := s.Observe(live, false, 30); err != nil || !added {
		t.Fatal(added, err)
	}
	off := Observation{RoomID: 1, Live: false, Title: "bye", At: 5000, NotifyEnd: true}
	if added, err := s.Observe(off, false, 30); err != nil || !added {
		t.Fatal("end notice not added", added, err)
	}
	if added, err := s.Observe(off, false, 30); err != nil || added {
		t.Fatal("end notice duplicated", added, err)
	}
	var ends int
	rows, err := s.DB.Query("SELECT payload FROM jobs WHERE key LIKE '%:end'")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var p string
		_ = rows.Scan(&p)
		var n Notice
		if json.Unmarshal([]byte(p), &n) != nil || !n.IsEnd() || n.Start != live.Start || n.EndedAt != 5000 {
			t.Fatalf("bad end payload %s", p)
		}
		ends++
	}
	rows.Close()
	if ends != 1 {
		t.Fatal(ends)
	}
	// Disabled live-end keeps legacy behaviour.
	s2 := store(t)
	live.NotifyEnd = false
	_, _ = s2.Observe(live, false, 30)
	off.NotifyEnd = false
	if added, err := s2.Observe(off, false, 30); err != nil || added {
		t.Fatal("end notice added while disabled", added, err)
	}
}

type roomRecorder struct {
	mu    sync.Mutex
	texts []string
	cards []NoticeView
}

func (r *roomRecorder) Send(_ context.Context, text, _ string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.texts = append(r.texts, text)
	return nil
}

func (r *roomRecorder) SendNotice(_ context.Context, v NoticeView, text, _ string) error {
	r.mu.Lock()
	r.cards = append(r.cards, v)
	r.mu.Unlock()
	return r.Send(context.Background(), text, "")
}

func (r *roomRecorder) snapshot() ([]string, []NoticeView) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.texts...), append([]NoticeView(nil), r.cards...)
}

func TestMultiRoomWorkersIsolateStateAndFailures(t *testing.T) {
	c := activeConfig(t)
	c.Subscription.Rooms = []RoomSpec{{RoomID: 2222, Alias: "二号"}, {RoomID: 3333}}
	var probes sync.Map
	count := func(room int64) int32 {
		if v, ok := probes.Load(room); ok {
			return v.(*atomic.Int32).Load()
		}
		return 0
	}
	detector := testDetector(func(_ context.Context, rc Config) (Observation, error) {
		room := rc.Subscription.RoomID
		v, _ := probes.LoadOrStore(room, &atomic.Int32{})
		v.(*atomic.Int32).Add(1)
		switch room {
		case 2222:
			// Permanently failing room must not block the others.
			return Observation{}, &RemoteError{"Bilibili", "wrong_room", false}
		case 3333:
			return Observation{RoomID: 3333, Live: true, Title: "three", Start: "2026-10-04T12:00:00.000Z", At: time.Now().UnixMilli()}, nil
		}
		return Observation{RoomID: 11163068, Live: true, Title: "one", Start: "2026-10-04T12:00:00.000Z", At: time.Now().UnixMilli()}, nil
	})
	rec := &roomRecorder{}
	root := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- RunSupervised(ctx, root, c, NewHTTP(), Dependencies{Detector: detector, Notifier: rec})
	}()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		texts, _ := rec.snapshot()
		if len(texts) >= 2 && count(2222) >= 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond)
	st, stErr := ReadStatus(secondaryRoot(root, 2222))
	primary, pErr := ReadStatus(root)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	texts, cards := rec.snapshot()
	if len(texts) != 2 || len(cards) != 2 {
		t.Fatalf("expected one start notice per healthy room, got %v", texts)
	}
	if count(1616) == 0 || count(3333) == 0 || count(2222) == 0 {
		t.Fatal("not all rooms probed", count(1616), count(2222), count(3333))
	}
	joined := strings.Join(texts, "\n")
	_ = joined
	for _, file := range []string{"var/state.sqlite", "var/status.json", "var/rooms/room-3333/var/state.sqlite", "var/rooms/room-2222/var/status.json"} {
		if _, err := os.Stat(filepath.Join(root, file)); err != nil {
			t.Fatalf("missing isolated state %s: %v", file, err)
		}
	}
	db, err := OpenStore(filepath.Join(root, "var/rooms/room-3333/var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n int
	if err = db.DB.QueryRow("SELECT count(*) FROM jobs WHERE key LIKE '3333:%'").Scan(&n); err != nil || n != 1 {
		t.Fatal("secondary room state not isolated", n, err)
	}
	if err = db.DB.QueryRow("SELECT count(*) FROM observations WHERE room=11163068").Scan(&n); err != nil || n != 0 {
		t.Fatal("primary observation leaked into secondary store", n, err)
	}
	if stErr != nil || st.State != "blocked" {
		t.Fatalf("failing room status = %+v %v", st.State, err)
	}
	if pErr != nil || primary.State != "healthy" {
		t.Fatalf("primary affected by failing room: %+v %v", primary.State, err)
	}
}

func TestSecondaryRoomFailureRestartsWithoutStoppingPrimary(t *testing.T) {
	c := activeConfig(t)
	c.Subscription.Rooms = []RoomSpec{{RoomID: 2222}}
	var secondaryCalls atomic.Int32
	open := func(ctx context.Context, root string, rc Config) (Repository, error) {
		if rc.Subscription.RoomID == 2222 && secondaryCalls.Add(1) <= 2 {
			return nil, errors.New("simulated storage failure")
		}
		return OpenRepository(ctx, root, rc)
	}
	rec := &roomRecorder{}
	detector := testDetector(func(_ context.Context, rc Config) (Observation, error) {
		return Observation{RoomID: rc.Subscription.RoomID, Live: true, Start: "s", At: time.Now().UnixMilli()}, nil
	})
	root := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- RunSupervised(ctx, root, c, NewHTTP(), Dependencies{Detector: detector, Notifier: rec, OpenRepository: open})
	}()
	deadline := time.Now().Add(18 * time.Second)
	for time.Now().Before(deadline) {
		texts, _ := rec.snapshot()
		if len(texts) >= 2 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	texts, _ := rec.snapshot()
	if len(texts) != 2 || secondaryCalls.Load() < 3 {
		t.Fatalf("secondary not restarted independently: texts=%v calls=%d", texts, secondaryCalls.Load())
	}
}
