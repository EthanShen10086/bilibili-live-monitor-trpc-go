package eventplatform

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/domain"
	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/secrets"
	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/store"
	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/monitor"
	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/observability"
)

type epStep struct {
	match    string
	rows     [][]driver.Value
	affected int64
	err      error
}

type epHandler struct {
	mu    sync.Mutex
	steps []epStep
	idx   int
}

func (h *epHandler) next(q string) epStep {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.idx < len(h.steps) {
		s := h.steps[h.idx]
		if s.match == "" || strings.Contains(q, s.match) {
			h.idx++
			return s
		}
	}
	return epStep{affected: 1}
}

var (
	epMu   sync.Mutex
	epReg  = map[string]*epHandler{}
	epOnce sync.Once
	epSeq  int
)

type epDriver struct{}

func (epDriver) Open(name string) (driver.Conn, error) {
	epMu.Lock()
	h := epReg[name]
	epMu.Unlock()
	if h == nil {
		return nil, errors.New("unknown ep stub")
	}
	return &epConn{h: h}, nil
}

type epConn struct{ h *epHandler }

func (*epConn) Prepare(string) (driver.Stmt, error)      { return nil, errors.New("unsupported") }
func (*epConn) Close() error                             { return nil }
func (*epConn) Begin() (driver.Tx, error)                { return &epTx{}, nil }
func (*epConn) CheckNamedValue(*driver.NamedValue) error { return nil }
func (*epConn) Ping(context.Context) error               { return nil }
func (*epConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return &epTx{}, nil
}

func (c *epConn) ExecContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	s := c.h.next(q)
	if s.err != nil {
		return nil, s.err
	}
	return driver.RowsAffected(s.affected), nil
}

func (c *epConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	s := c.h.next(q)
	if s.err != nil {
		return nil, s.err
	}
	var cols []string
	if len(s.rows) > 0 {
		cols = make([]string, len(s.rows[0]))
		for i := range cols {
			cols[i] = fmt.Sprintf("c%d", i)
		}
	}
	return &epRows{cols: cols, rows: s.rows}, nil
}

type epTx struct{}

func (*epTx) Commit() error   { return nil }
func (*epTx) Rollback() error { return nil }

type epRows struct {
	cols []string
	rows [][]driver.Value
	pos  int
}

func (r *epRows) Columns() []string { return r.cols }
func (r *epRows) Close() error      { return nil }
func (r *epRows) Next(dest []driver.Value) error {
	if r.pos >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.pos])
	r.pos++
	return nil
}

func newEPDB(t *testing.T, steps []epStep) *store.DB {
	t.Helper()
	epOnce.Do(func() { sql.Register("ep_rt_stub", epDriver{}) })
	epMu.Lock()
	epSeq++
	dsn := fmt.Sprintf("ep-%d", epSeq)
	epReg[dsn] = &epHandler{steps: steps}
	epMu.Unlock()
	t.Cleanup(func() {
		epMu.Lock()
		delete(epReg, dsn)
		epMu.Unlock()
	})
	raw, err := sql.Open("ep_rt_stub", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	k := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	v, err := secrets.New("k1", map[string]string{"k1": k})
	if err != nil {
		t.Fatal(err)
	}
	return &store.DB{SQL: raw, Vault: v}
}

type fakeDetector struct {
	obs monitor.Observation
	err error
}

func (f fakeDetector) Probe(context.Context, monitor.Config) (monitor.Observation, error) {
	return f.obs, f.err
}

func TestTypeNameAndDetectPaths(t *testing.T) {
	if typeName(nil) != "success" || typeName(domain.ErrConflict) != "conflict" || typeName(errors.New("x")) != "dependency_or_operation" {
		t.Fatal("unexpected typeName result")
	}
	ctx := context.Background()
	now := time.Now().UTC()
	allDay := domain.Policy{Timezone: "Asia/Shanghai", Weekdays: []int{1, 2, 3, 4, 5, 6, 7}, Start: "00:00", End: "24:00", IntervalSeconds: 30, NotifiedSeconds: 120, TTLMinutes: 30}
	polRaw, _ := json.Marshal(allDay)
	liveObs := monitor.Observation{RoomID: 100, Live: true, Start: "2027-01-01 10:00:00", At: now.UnixMilli()}
	liveObsRaw, _ := json.Marshal(liveObs)
	prevObsRaw, _ := json.Marshal(monitor.Observation{RoomID: 100, Live: false})

	// 1. Out of window -> Acquire + Delay
	db1 := newEPDB(t, []epStep{
		{match: "FROM ep_subscriptions", rows: nil},
		{match: "INSERT INTO ep_rooms"},
		{match: "UPDATE ep_rooms SET owner", affected: 1},
		{match: "UPDATE ep_rooms SET next_probe", affected: 1},
	})
	if err := detect(ctx, 100, "w1", fakeDetector{}, store.Control{DB: db1}, store.Events{DB: db1}, store.Notifications{DB: db1}); err != nil {
		t.Fatalf("detect out of window: %v", err)
	}

	// 2. In window + probe error -> Delay
	db2 := newEPDB(t, []epStep{
		{match: "FROM ep_subscriptions", rows: [][]driver.Value{{"t1", "s1", int64(100), true, polRaw, int64(1), now}}},
		{match: "FROM ep_subscription_targets", rows: [][]driver.Value{{"tg1"}}},
		{match: "INSERT INTO ep_rooms"},
		{match: "UPDATE ep_rooms SET owner", affected: 1},
		{match: "UPDATE ep_rooms SET next_probe", affected: 1},
	})
	if err := detect(ctx, 100, "w1", fakeDetector{err: errors.New("probe err")}, store.Control{DB: db2}, store.Events{DB: db2}, store.Notifications{DB: db2}); err == nil {
		t.Fatal("expected probe error")
	}

	// 3. In window + live observation + LiveSnapshots + AllSent + Observe
	db3 := newEPDB(t, []epStep{
		{match: "FROM ep_subscriptions", rows: [][]driver.Value{{"t1", "s1", int64(100), true, polRaw, int64(1), now}}},
		{match: "FROM ep_subscription_targets", rows: [][]driver.Value{{"tg1"}}},
		{match: "INSERT INTO ep_rooms"},
		{match: "UPDATE ep_rooms SET owner", affected: 1},
		{match: "SELECT room,session_key,observation FROM ep_rooms", rows: [][]driver.Value{{int64(100), "2027-01-01 10:00:00", liveObsRaw}}},
		{match: "SELECT count(*) FROM ep_jobs", rows: [][]driver.Value{{int64(1)}}},
		{match: "SELECT observation,session_key FROM ep_rooms", rows: [][]driver.Value{{prevObsRaw, ""}}},
		{match: "INSERT INTO ep_events"},
		{match: "UPDATE ep_rooms SET observation"},
	})
	if err := detect(ctx, 100, "w1", fakeDetector{obs: liveObs}, store.Control{DB: db3}, store.Events{DB: db3}, store.Notifications{DB: db3}); err != nil {
		t.Fatalf("detect live: %v", err)
	}
}

func TestRunDetectorSenderSnapshotsAndWorker(t *testing.T) {
	now := time.Now().UTC()
	polRaw, _ := json.Marshal(domain.Policy{Timezone: "Asia/Shanghai", Weekdays: []int{1, 2, 3, 4, 5, 6, 7}, Start: "00:00", End: "24:00", IntervalSeconds: 60, NotifiedSeconds: 300, TTLMinutes: 30})
	liveObs := monitor.Observation{RoomID: 100, Live: true, Start: "2027-01-01 10:00:00", At: now.UnixMilli()}
	liveObsRaw, _ := json.Marshal(liveObs)

	// routeLiveSnapshots
	dbSnap := newEPDB(t, []epStep{
		{match: "SELECT room,session_key,observation FROM ep_rooms", rows: [][]driver.Value{{int64(100), "s1", liveObsRaw}}},
		{match: "SELECT EXISTS", rows: [][]driver.Value{{true}}},
		{match: "FROM ep_subscriptions", rows: [][]driver.Value{{"t1", "sub1", int64(100), true, polRaw, int64(1), now}}},
		{match: "FROM ep_subscription_targets", rows: [][]driver.Value{{"tg1"}}},
		{match: "INSERT INTO ep_jobs", affected: 1},
	})
	if err := routeLiveSnapshots(context.Background(), store.Control{DB: dbSnap}, store.Events{DB: dbSnap}, store.Notifications{DB: dbSnap}); err != nil {
		t.Fatalf("routeLiveSnapshots: %v", err)
	}

	// runDetectorRole
	dbDet := newEPDB(t, []epStep{
		{match: "SELECT s.room FROM", rows: [][]driver.Value{{int64(100)}}},
		{match: "FROM ep_subscriptions", rows: nil},
		{match: "INSERT INTO ep_rooms"},
		{match: "UPDATE ep_rooms SET owner", affected: 0},
	})
	ctx1, cancel1 := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel1()
	if err := runDetectorRole(ctx1, "w1", fakeDetector{}, store.Control{DB: dbDet}, store.Events{DB: dbDet}, store.Notifications{DB: dbDet}); err != nil {
		t.Fatalf("runDetectorRole: %v", err)
	}

	// runSenderRole
	dbSend := newEPDB(t, []epStep{
		{match: "UPDATE ep_jobs SET state='expired'"},
		{match: "SELECT j.id", rows: [][]driver.Value{{"j1", "t1", "s1", "tg1", "ev1", "hi", int64(0), now.Add(time.Hour), now, "", ""}}},
		{match: "UPDATE ep_jobs SET state='sending'", affected: 1},
		// ResolveTarget returns error -> sender finishes with error
		{match: "FROM ep_targets", rows: nil},
		{match: "UPDATE ep_jobs SET state=$3", affected: 1},
	})
	ctx2, cancel2 := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel2()
	h := monitor.NewHTTP()
	defer h.Client.CloseIdleConnections()
	if err := runSenderRole(ctx2, Config{}, h, "w1", store.Control{DB: dbSend}, store.Notifications{DB: dbSend}); err != nil {
		t.Fatalf("runSenderRole: %v", err)
	}

	// runWorker + workerListener + serveWorkerHealth
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "trpc.yaml")
	trpcYAML := "server:\n  app: live\n  server: platform\n  service:\n    - name: trpc.live.platform.API\n      ip: 127.0.0.1\n      port: 0\n      network: tcp\n      protocol: http\n"
	if err := os.WriteFile(cfgPath, []byte(trpcYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	var legacy monitor.Config
	legacy.Observability.ServiceName = "test-worker"
	tel, err := observability.New(context.Background(), legacy)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tel.Close() }()
	dbW := newEPDB(t, []epStep{
		{match: "SELECT count(*) FROM ep_events", rows: [][]driver.Value{{int64(2)}}},
		{match: "SELECT state,count(*) FROM ep_jobs", rows: [][]driver.Value{{"sent", int64(3)}}},
	})
	ctxW, cancelW := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancelW()
	if err := runWorker(ctxW, cfgPath, dbW, tel, store.Events{DB: dbW}, store.Notifications{DB: dbW}, 30, func(ctx context.Context) error {
		<-ctx.Done()
		return nil
	}); err != nil {
		t.Fatalf("runWorker: %v", err)
	}

	// serveWorkerHealth directly + HTTP probe
	ln, err := workerListener(context.Background(), cfgPath)
	if err != nil {
		t.Fatalf("workerListener: %v", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	ctxH, cancelH := context.WithCancel(context.Background())
	doneH := make(chan error, 1)
	go func() { doneH <- serveWorkerHealth(ctxH, ln, mux) }()
	resp, err := http.Get("http://" + ln.Addr().String() + "/livez")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /livez: %v %v", resp, err)
	}
	_ = resp.Body.Close()
	cancelH()
	if err := <-doneH; err != nil {
		t.Fatalf("serveWorkerHealth shutdown: %v", err)
	}

	// serve (bad config path returns error cleanly without racing trpc-go Close)
	if err := serve(context.Background(), filepath.Join(dir, "missing.yaml"), mux); err == nil {
		t.Fatal("expected error for missing trpc config")
	}
	_ = httptest.NewRecorder()
}

func TestImportValidationAndSQLiteRead(t *testing.T) {
	ctx := context.Background()
	// stopped=false or empty owner
	if _, err := Import(ctx, Config{}, t.TempDir(), "", "owner", false); err == nil {
		t.Fatal("expected error when stopped=false")
	}
	if _, err := Import(ctx, Config{}, t.TempDir(), "", "", true); err == nil {
		t.Fatal("expected error when owner empty")
	}
	// missing config
	if _, err := Import(ctx, Config{}, t.TempDir(), "x.sqlite", "owner", true); err == nil {
		t.Fatal("expected error when config missing")
	}
	// valid config + valid sqlite file -> reads sqlite then fails at store.Open unreachable
	dir := t.TempDir()
	cfgYAML := `subscription:
  room_id: 100
detector:
  mode: polling
  polling:
    interval_seconds: 30
    timeout_seconds: 5
schedule:
  timezone: Asia/Shanghai
  weekdays: [1, 2, 3, 4, 5, 6, 7]
  start: "00:00"
  end: "24:00"
notification:
  mode: feishu_group
  pending_ttl_minutes: 30
  group:
    webhook_env: TEST_EP_WH
    secret_env: TEST_EP_SEC
deployment:
  active: local
`
	t.Setenv("TEST_EP_WH", "https://open.feishu.cn/open-apis/bot/v2/hook/abc")
	t.Setenv("TEST_EP_SEC", "sec")
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	sqlitePath := filepath.Join(dir, "state.sqlite")
	st, err := monitor.OpenStore(sqlitePath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Observe(monitor.Observation{RoomID: 100, Live: true, Start: "2027-01-01 10:00:00", At: time.Now().UnixMilli()}, false, 30); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()
	// Import reads sqlite completely and fails cleanly at unreachable postgres
	c := Config{DSN: "postgres://u:p@127.0.0.1:1/db?connect_timeout=1"}
	ctxImp, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	if _, err := Import(ctxImp, c, dir, sqlitePath, "owner-1", true); err == nil {
		t.Fatal("expected error connecting to unreachable postgres")
	}
}
