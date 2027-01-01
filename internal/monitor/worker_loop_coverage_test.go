package monitor

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type stubLeader struct {
	ok  bool
	err error
}

func (s stubLeader) Leadership() (bool, error) { return s.ok, s.err }

type stubStreams struct {
	pubErr  error
	recvErr error
	ackErr  error
	job     *Job
	id      string
}

func (s *stubStreams) Publish(context.Context) error { return s.pubErr }
func (s *stubStreams) Receive(context.Context) (*Job, string, error) {
	return s.job, s.id, s.recvErr
}
func (s *stubStreams) Ack(context.Context, string) error { return s.ackErr }
func (s *stubStreams) Close() error                      { return nil }

type stubNotifier struct{ err error }

func (s stubNotifier) Send(context.Context, string, string) error { return s.err }

type loopDetector struct {
	obs Observation
	err error
}

func (s loopDetector) Probe(context.Context, Config) (Observation, error) { return s.obs, s.err }

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func jsonResponse(body string, status int) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}
}

func baseWorkerConfig() Config {
	var cfg Config
	cfg.Subscription.RoomID = 100
	cfg.Detector.Mode = "polling"
	interval := 30
	cfg.Detector.Polling.Interval = &interval
	cfg.Detector.Polling.Timeout = 5
	cfg.Schedule.Timezone = "Asia/Shanghai"
	cfg.Schedule.Weekdays = []int{1, 2, 3, 4, 5, 6, 7}
	cfg.Schedule.Start = "00:00"
	cfg.Schedule.End = "24:00"
	cfg.Notification.TTL = 30
	cfg.Deployment.Active = nativeSide()
	return cfg
}

func newTestWorker(t *testing.T, cfg Config) *workerLoop {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "var"), 0o700); err != nil {
		t.Fatal(err)
	}
	st, err := OpenStore(filepath.Join(dir, "var", "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	h := NewHTTP()
	t.Cleanup(h.Client.CloseIdleConnections)
	deps := resolveDependencies(cfg, h, Dependencies{Notifier: stubNotifier{}})
	return &workerLoop{
		root:            dir,
		c:               cfg,
		h:               h,
		deps:            deps,
		lifeCtx:         context.Background(),
		db:              st,
		queue:           QueueSchedule{Store: st, Dirty: true, Counts: map[string]int{}},
		writer:          newStatusReporter(filepath.Join(dir, "var", "status.json")),
		s:               initialStatus(cfg, "test", time.Now()),
		deliveryDone:    make(chan deliveryResult, 1),
		currentInterval: cfg.PollingSeconds(),
	}
}

func TestWorkerLoopDeliveryWindowAndDispatch(t *testing.T) {
	cfg := baseWorkerConfig()
	w := newTestWorker(t, cfg)
	officialCfg := cfg
	officialCfg.Detector.Mode = "official"
	_ = initialStatus(officialCfg, "test", time.Now())

	w.queue.Counts = map[string]int{"expired": 2}
	if err := w.report(); err != nil {
		t.Fatal(err)
	}

	payload, _ := json.Marshal(Notice{Observation: Observation{RoomID: 100, Live: true, Title: "t"}, Key: "job-ok"})
	job := &Job{Key: "job-ok", Payload: string(payload)}
	if err := w.finishDelivery(deliveryResult{job: job}); err != nil {
		t.Fatalf("finish sent: %v", err)
	}
	failJob := &Job{Key: "job-fail", Payload: string(payload)}
	if err := w.finishDelivery(deliveryResult{job: failJob, err: &RemoteError{"Notifier", "network_or_timeout", true}}); err != nil {
		t.Fatalf("finish failed: %v", err)
	}
	w.streams = &stubStreams{ackErr: errors.New("ack failed")}
	if err := w.finishDelivery(deliveryResult{job: failJob, err: errors.New("permanent"), messageID: "2-0"}); err != nil {
		t.Fatalf("finish ack: %v", err)
	}
	if w.s.QueueError == "" {
		t.Fatal("expected queue ack error")
	}

	w.inFlight = job
	w.deliveryDone <- deliveryResult{job: job}
	if err := w.drainDelivery(); err != nil {
		t.Fatalf("drain: %v", err)
	}

	until := time.Now().Add(time.Hour).Format(time.RFC3339)
	if err := AtomicJSON(filepath.Join(w.root, TemporaryOverrideFile), TemporaryOverride{Until: until, Reason: "temp", CreatedAt: time.Now().Format(time.RFC3339)}); err != nil {
		t.Fatal(err)
	}
	w.distributed = true
	w.leader = stubLeader{ok: true}
	if _, _, err := w.evaluateWindow(time.Now()); err != nil {
		t.Fatal(err)
	}
	w.leader = stubLeader{err: errors.New("lease")}
	if _, _, err := w.evaluateWindow(time.Now()); err == nil {
		t.Fatal("expected leadership error")
	}
	w.leader = stubLeader{ok: false}
	outside := cfg
	outside.Schedule.Start = "18:00"
	outside.Schedule.End = "18:01"
	outside.Schedule.Weekdays = []int{1}
	w.c = outside
	_ = os.Remove(filepath.Join(w.root, TemporaryOverrideFile))
	if _, err := w.handleOutsideWindow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if w.s.State != "standby" {
		t.Fatalf("expected standby, got %q", w.s.State)
	}
	w.c.Platform.Role = "sender"
	if _, err := w.handleOutsideWindow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if w.s.State != "healthy" {
		t.Fatalf("expected sender healthy, got %q", w.s.State)
	}
	w.c = cfg
	w.distributed = false

	off := NewOfficial(cfg, w.h, 100)
	off.game = "game-1"
	w.official = off
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	skip, err := w.handleOutsideWindow(canceled)
	if err != nil || !skip {
		t.Fatalf("cleanup failure skip=%v err=%v", skip, err)
	}

	w.official = NewOfficial(cfg, w.h, 100)
	w.official.game = "game-1"
	w.s.State = "session_cleanup_failed"
	skip, err = w.stepOfficial(canceled, time.Now(), false)
	if err != nil || !skip {
		t.Fatalf("stepOfficial cleanup skip=%v err=%v", skip, err)
	}
	w.official = NewOfficial(cfg, w.h, 100)
	w.official.game = "game-1"
	w.s.State = "session_cleanup_failed"
	w.blocked = true
	if _, err := w.stepOfficial(context.Background(), time.Now(), false); err != nil {
		t.Fatal(err)
	}

	w.deps.Detector = loopDetector{err: &RemoteError{"Official", "invalid_app_id", false}}
	w.official = nil
	w.blocked = false
	w.next = time.Time{}
	w.c.Detector.Mode = "official"
	if _, err := w.stepOfficial(context.Background(), time.Now(), true); err != nil {
		t.Fatal(err)
	}
	w.deps.Detector = loopDetector{obs: Observation{RoomID: 100, Live: true, Title: "live", At: time.Now().UnixMilli()}}
	w.next = time.Time{}
	w.blocked = false
	if _, err := w.startOfficial(context.Background(), true); err != nil {
		t.Fatal(err)
	}

	w.official = NewOfficial(cfg, w.h, 100)
	w.official.lastAck = time.Now()
	w.official.lastGame = time.Now()
	w.official.Events <- Observation{RoomID: 100, Live: true, Title: "evt", At: time.Now().UnixMilli()}
	w.drainOfficial(context.Background(), true)
	w.official.setError(&RemoteError{"Official", "socket_closed", true})
	w.drainOfficial(context.Background(), false)
	w.official = NewOfficial(cfg, w.h, 100)
	w.official.game = "game-1"
	w.official.setError(&RemoteError{"Official", "socket_closed", false})
	w.drainOfficial(context.Background(), false)
	if w.s.State != "session_cleanup_failed" {
		t.Fatalf("expected cleanup failed, got %q", w.s.State)
	}

	w.official = NewOfficial(cfg, w.h, 100)
	w.official.lastAck = time.Now()
	w.official.lastGame = time.Now()
	w.s.State = "healthy"
	w.official.Changed <- struct{}{}
	if err := w.waitNext(context.Background(), true, false); err != nil {
		t.Fatal(err)
	}
	w.official.Events <- Observation{RoomID: 100, Live: false, At: time.Now().UnixMilli()}
	if err := w.waitNext(context.Background(), true, true); err != nil {
		t.Fatal(err)
	}
	w.deliveryDone <- deliveryResult{job: &Job{Key: "job-ok", Payload: string(payload)}}
	if err := w.waitNext(context.Background(), false, false); err != nil {
		t.Fatal(err)
	}
	w.deliveryDone <- deliveryResult{job: &Job{Key: "job-step", Payload: string(payload)}}
	if err := w.step(canceled); err != nil {
		t.Fatal(err)
	}

	w.official = nil
	w.c.Detector.Mode = "polling"
	w.deps.Detector = loopDetector{obs: Observation{RoomID: 100, Live: false, At: time.Now().UnixMilli()}}
	w.next = time.Time{}
	w.blocked = false
	if err := w.step(canceled); err != nil {
		t.Fatalf("poll step: %v", err)
	}
	w.c.Detector.Mode = "official"
	w.deps.Detector = loopDetector{err: errors.New("probe failed")}
	w.next = time.Time{}
	if err := w.step(canceled); err != nil {
		t.Fatalf("official step: %v", err)
	}

	w.nextCleanup = time.Now().Add(-time.Second)
	if err := w.cleanupHistory(); err != nil {
		t.Fatal(err)
	}

	bad := &Job{Key: "bad", Payload: "{"}
	w.streams = &stubStreams{job: bad, id: "9-0"}
	w.nextStream = time.Time{}
	w.inFlight = nil
	if err := w.dispatchJob(context.Background()); err == nil {
		t.Fatal("expected invalid payload")
	}
	endPayload, _ := json.Marshal(Notice{Observation: Observation{RoomID: 100}, Key: "end", Kind: "end"})
	w.streams = &stubStreams{job: &Job{Key: "end", Payload: string(endPayload)}, id: "10-0"}
	w.nextStream = time.Time{}
	w.distributed = true
	w.c.Platform.SubscriptionID = "sub-1"
	if err := w.dispatchJob(context.Background()); err != nil {
		t.Fatal(err)
	}
	if w.inFlight != nil {
		select {
		case result := <-w.deliveryDone:
			_ = w.finishDelivery(result)
		case <-time.After(3 * time.Second):
			t.Fatal("delivery did not finish")
		}
	}
	w.streams = &stubStreams{pubErr: errors.New("redis down")}
	w.nextStream = time.Time{}
	w.inFlight = nil
	if err := w.dispatchJob(context.Background()); err != nil {
		t.Fatal(err)
	}
	if w.s.QueueError == "" {
		t.Fatal("expected redis queue error")
	}
}

func TestOfficialAPIAndStartErrorBranches(t *testing.T) {
	cfg := baseWorkerConfig()
	cfg.Detector.Mode = "official"
	cfg.Detector.Official.AppID = "TEST_OFF_APP"
	cfg.Detector.Official.Anchor = "TEST_OFF_ANCHOR"
	cfg.Detector.Official.KeyID = "TEST_OFF_KEY"
	cfg.Detector.Official.KeySecret = "TEST_OFF_SECRET"
	h := NewHTTP()
	defer h.Client.CloseIdleConnections()
	var body string
	h.Client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if !strings.Contains(r.URL.Host, "biliapi.com") {
			return nil, errors.New("blocked " + r.URL.Host)
		}
		return jsonResponse(body, 200), nil
	})
	off := NewOfficial(cfg, h, 100)
	if err := off.Start(context.Background()); err == nil {
		t.Fatal("expected invalid app id")
	}
	t.Setenv("TEST_OFF_APP", "123")
	body = "{"
	if err := off.Start(context.Background()); err == nil {
		t.Fatal("expected invalid response")
	}
	body = "{\"code\":4001}"
	if err := off.Start(context.Background()); err == nil {
		t.Fatal("expected official code error")
	}
	body = "{\"code\":1234}"
	if err := off.Start(context.Background()); err == nil {
		t.Fatal("expected retryable official code")
	}
	body = "{\"code\":0,\"data\":\"bad\"}"
	if err := off.Start(context.Background()); err == nil {
		t.Fatal("expected session schema")
	}
	body = "{\"code\":0,\"data\":{\"game_info\":{\"game_id\":\"g\"},\"anchor_info\":{\"room_id\":999},\"websocket_info\":{\"auth_body\":\"a\",\"wss_link\":[\"wss://127.0.0.1:1/sub\"]}}}"
	if err := off.Start(context.Background()); err == nil {
		t.Fatal("expected room mismatch")
	}
	body = "{\"code\":0,\"data\":{\"game_info\":{\"game_id\":\"\"},\"anchor_info\":{\"room_id\":100},\"websocket_info\":{\"auth_body\":\"\",\"wss_link\":[]}}}"
	if err := off.Start(context.Background()); err == nil {
		t.Fatal("expected session schema missing socket")
	}
	body = "{\"code\":0,\"data\":{\"game_info\":{\"game_id\":\"g\"},\"anchor_info\":{\"room_id\":100},\"websocket_info\":{\"auth_body\":\"a\",\"wss_link\":[\"ws://127.0.0.1:1/sub\"]}}}"
	if err := off.Start(context.Background()); err == nil {
		t.Fatal("expected invalid wss")
	}
	body = "{\"code\":0,\"data\":{\"game_info\":{\"game_id\":\"g\"},\"anchor_info\":{\"room_id\":100},\"websocket_info\":{\"auth_body\":\"a\",\"wss_link\":[\"wss://127.0.0.1:1/sub\"]}}}"
	if err := off.Start(context.Background()); err == nil {
		t.Fatal("expected socket connect failure")
	}

	if _, err := OfficialObservation([]byte("{"), 100, time.Now()); err == nil {
		t.Fatal("expected event schema")
	}
	if _, err := OfficialObservation([]byte("{\"cmd\":\"LIVE_OPEN_PLATFORM_INTERACTION_END\"}"), 100, time.Now()); err == nil {
		t.Fatal("expected session ended")
	}
	if obs, err := OfficialObservation([]byte("{\"cmd\":\"OTHER\"}"), 100, time.Now()); err != nil || obs != nil {
		t.Fatalf("ignored cmd: %v %v", obs, err)
	}
	if _, err := OfficialObservation([]byte("{\"cmd\":\"LIVE_OPEN_PLATFORM_LIVE_START\",\"data\":{\"room_id\":100}}"), 100, time.Now()); err == nil {
		t.Fatal("expected missing title")
	}
	obs, err := OfficialObservation([]byte("{\"cmd\":\"LIVE_OPEN_PLATFORM_LIVE_END\",\"data\":{\"room_id\":100,\"live_start_time\":1735700000}}"), 100, time.Now())
	if err != nil || obs == nil || obs.Live {
		t.Fatalf("end observation: %+v %v", obs, err)
	}
	if err := DecodeFrames(frameVersion(9, 5, []byte("x")), 0, func(uint32, []byte) error { return nil }); err == nil {
		t.Fatal("expected unknown version")
	}
	if err := DecodeFrames(frameVersion(2, 5, []byte("not-zlib")), 0, func(uint32, []byte) error { return nil }); err == nil {
		t.Fatal("expected invalid compressed frame")
	}

	off.game = "game-1"
	off.lastAck = time.Now()
	off.lastGame = time.Now().Add(-time.Minute)
	body = "{\"code\":0,\"data\":{}}"
	if err := off.Tick(context.Background()); err != nil {
		t.Fatalf("heartbeat api: %v", err)
	}
	t.Setenv("TEST_OFF_APP", "")
	if err := off.Stop(context.Background()); err == nil {
		t.Fatal("expected invalid app id on stop")
	}
	t.Setenv("TEST_OFF_APP", "123")
	off.game = "game-1"
	body = "{\"code\":7001}"
	if err := off.Stop(context.Background()); err == nil {
		t.Fatal("expected stop api error")
	}
}

func frameVersion(version uint16, op uint32, body []byte) []byte {
	b := frame(op, body)
	binary.BigEndian.PutUint16(b[6:], version)
	return b
}

func TestOfficialHeartbeatTicker(t *testing.T) {
	var mu sync.Mutex
	saw := false
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			_, msg, err := c.ReadMessage()
			if err != nil {
				return
			}
			if len(msg) >= 12 && binary.BigEndian.Uint32(msg[8:]) == 2 {
				mu.Lock()
				saw = true
				mu.Unlock()
			}
		}
	}))
	defer srv.Close()
	conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	cfg := baseWorkerConfig()
	h := NewHTTP()
	defer h.Client.CloseIdleConnections()
	off := NewOfficial(cfg, h, 100)
	off.ws = conn
	go off.read()
	go off.heartbeat()
	deadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		ok := saw
		mu.Unlock()
		if ok {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	mu.Lock()
	ok := saw
	mu.Unlock()
	if !ok {
		t.Fatal("heartbeat frame not received")
	}
	_ = conn.Close()
	select {
	case <-off.done:
	case <-time.After(3 * time.Second):
		t.Fatal("read loop did not stop")
	}
}
