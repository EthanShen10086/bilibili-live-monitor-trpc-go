package monitor

import (
	"context"
	"database/sql/driver"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func nativeSide() string {
	if runtime.GOOS == "darwin" {
		return "local"
	}
	return "cloud"
}

func writeCLIConfig(t *testing.T, dir, extra string) {
	t.Helper()
	cfg := "subscription:\n  room_id: 100\ndetector:\n  mode: polling\n  polling:\n    interval_seconds: 30\n    timeout_seconds: 5\nschedule:\n  timezone: Asia/Shanghai\n  weekdays: [1, 2, 3, 4, 5, 6, 7]\n  start: \"00:00\"\n  end: \"24:00\"\nnotification:\n  mode: feishu_group\n  pending_ttl_minutes: 30\n  group:\n    webhook_env: TEST_GAP_WH\n    secret_env: TEST_GAP_SEC\ndeployment:\n  active: " + nativeSide() + "\n" + extra
	t.Setenv("TEST_GAP_WH", "https://open.feishu.cn/open-apis/bot/v2/hook/abc")
	t.Setenv("TEST_GAP_SEC", "sec")
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
}

func stubDefaultTransport(t *testing.T, failProbe bool) {
	t.Helper()
	orig := http.DefaultTransport
	http.DefaultTransport = transport(func(r *http.Request) (*http.Response, error) {
		host := r.URL.Host
		switch {
		case strings.Contains(host, "api.live.bilibili.com"):
			if failProbe {
				return response("{\"code\":-1}", 200), nil
			}
			room := r.URL.Query().Get("room_id")
			if room == "" {
				room = "100"
			}
			return response("{\"code\":0,\"data\":{\"room_id\":"+room+",\"short_id\":0,\"live_status\":0,\"title\":\"offline\",\"live_time\":\"\",\"uname\":\"tester\"}}", 200), nil
		case strings.Contains(host, "open.feishu.cn"):
			return response("{\"code\":0}", 200), nil
		default:
			return nil, errors.New("unexpected host " + host)
		}
	})
	t.Cleanup(func() { http.DefaultTransport = orig })
}

func TestCLIProbeNotificationHealthAndStatusBranches(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	writeCLIConfig(t, dir, "")
	st, err := OpenStore(filepath.Join(dir, "var", "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	_ = st.Close()
	stubDefaultTransport(t, false)

	if err := CLI(ctx, Options{Root: dir, Args: []string{"probe"}}); err != nil {
		t.Fatalf("probe: %v", err)
	}
	if err := CLI(ctx, Options{Root: dir, Probe: true, Args: []string{"check-config"}}); err != nil {
		t.Fatalf("check-config --probe: %v", err)
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"test-notification"}}); err != nil {
		t.Fatalf("test-notification: %v", err)
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"healthcheck", "bogus"}}); err == nil {
		t.Fatal("expected bad healthcheck kind")
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"healthcheck", "live"}}); err == nil {
		t.Fatal("expected unhealthy live")
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"backup"}}); err == nil {
		t.Fatal("expected backup missing target")
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"restore"}}); err == nil {
		t.Fatal("expected restore missing source")
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"help"}}); err != nil {
		t.Fatalf("help: %v", err)
	}

	multi := t.TempDir()
	writeCLIConfig(t, multi, "")
	raw, _ := os.ReadFile(filepath.Join(multi, "config.yaml"))
	raw = []byte(strings.Replace(string(raw), "  room_id: 100\n", "  room_id: 100\n  rooms:\n    - room_id: 100\n      alias: primary\n    - room_id: 200\n      alias: second\n", 1))
	if err := os.WriteFile(filepath.Join(multi, "config.yaml"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := CLI(ctx, Options{Root: multi, Args: []string{"probe"}}); err != nil {
		t.Fatalf("multi probe: %v", err)
	}
	if err := CLI(ctx, Options{Root: multi, Probe: true, Args: []string{"check-config"}}); err != nil {
		t.Fatalf("multi check-config probe: %v", err)
	}
	if err := CLI(ctx, Options{Root: multi, Args: []string{"test-notification"}}); err != nil {
		t.Fatalf("multi test-notification: %v", err)
	}

	host, _ := os.Hostname()
	if err := AtomicJSON(filepath.Join(dir, "var", "status.json"), Status{Running: true, Host: host, PID: os.Getpid(), State: "healthy", Updated: time.Now().UnixMilli()}); err != nil {
		t.Fatal(err)
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"status", "--local-only"}}); err != nil {
		t.Fatalf("status local-only: %v", err)
	}

	cloud := t.TempDir()
	writeCLIConfig(t, cloud, "")
	b, _ := os.ReadFile(filepath.Join(cloud, "config.yaml"))
	b = []byte(strings.Replace(string(b), "active: "+nativeSide(), "active: cloud\n  cloud:\n    ssh_host: fake-cloud\n    install_dir: /srv/live", 1))
	if err := os.WriteFile(filepath.Join(cloud, "config.yaml"), b, 0o600); err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	writeFakeBin(t, bin, "ssh", "echo '{\"running\":true}'")
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	if err := CLI(ctx, Options{Root: cloud, Args: []string{"status"}}); err != nil {
		t.Fatalf("cloud status: %v", err)
	}
	writeFakeBin(t, bin, "ssh", "echo 'not-json'")
	if err := CLI(ctx, Options{Root: cloud, Args: []string{"status"}}); err == nil {
		t.Fatal("expected invalid cloud status JSON")
	}
	writeFakeBin(t, bin, "ssh", "exit 1")
	if err := CLI(ctx, Options{Root: cloud, Args: []string{"status"}}); err != nil {
		t.Fatalf("cloud status unavailable should still print: %v", err)
	}

	if err := CLI(ctx, Options{Root: dir, Args: []string{"dlq", "list", "--key", "k1"}}); err != nil {
		t.Fatalf("dlq list --key: %v", err)
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"dlq", "replay", "--key", "missing"}}); err != nil {
		t.Fatalf("dlq replay --key: %v", err)
	}

	pg := t.TempDir()
	writeCLIConfig(t, pg, "platform:\n  storage: postgres\n  subscription_id: sub-1\n  postgres:\n    dsn_env: TEST_GAP_PG_DSN\n")
	t.Setenv("TEST_GAP_PG_DSN", "")
	if err := CLI(ctx, Options{Root: pg, Args: []string{"backup", filepath.Join(pg, "b.sqlite")}}); err == nil {
		t.Fatal("expected postgres backup rejection")
	}
	if err := CLI(ctx, Options{Root: pg, Args: []string{"restore", filepath.Join(pg, "b.sqlite")}}); err == nil {
		t.Fatal("expected postgres restore rejection")
	}
	if err := CLI(ctx, Options{Root: pg, Args: []string{"platform-migrate"}}); err == nil {
		t.Fatal("expected missing DSN")
	}
	if err := CLI(ctx, Options{Root: pg, Args: []string{"platform-import-sqlite"}}); err == nil {
		t.Fatal("expected usage error")
	}

	t.Setenv("TEST_GAP_WH", "")
	if err := CLI(ctx, Options{Root: dir, Args: []string{"check-config"}}); err == nil {
		t.Fatal("expected credentials error")
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"confirm-start"}}); err == nil {
		t.Fatal("expected confirm-start credentials error")
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"retry-failed"}}); err == nil {
		t.Fatal("expected retry-failed credentials error")
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"test-notification"}}); err == nil {
		t.Fatal("expected test-notification credentials error")
	}
}

func TestSmallHelpersAndCaches(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "256MiB")
	if ConfigureMemoryLimit() != 0 {
		t.Fatal("expected 0 when GOMEMLIMIT set")
	}
	noopObserver{}.Report(Status{})
	_, end := noopObserver{}.Begin(context.Background(), "x")
	end(nil)

	ctx := context.Background()
	now := time.Now()
	cache := NewMemoryCache()
	calls := 0
	det := WithObservationCache(stubDetectorFunc(func(context.Context, Config) (Observation, error) {
		calls++
		return Observation{RoomID: 100, Live: true, At: now.UnixMilli()}, nil
	}), cache, func() time.Time { return now })
	var cfg Config
	cfg.Subscription.RoomID = 100
	interval := 30
	cfg.Detector.Polling.Interval = &interval
	if _, err := det.Probe(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	if _, err := det.Probe(ctx, cfg); err != nil || calls != 1 {
		t.Fatalf("expected cache hit, calls=%d err=%v", calls, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := det.Probe(canceled, cfg); err == nil {
		t.Fatal("expected canceled probe")
	}
	bad := WithObservationCache(stubDetectorFunc(func(context.Context, Config) (Observation, error) {
		return Observation{}, errors.New("probe failed")
	}), cache, time.Now)
	cfg.Subscription.RoomID = 999
	if _, err := bad.Probe(ctx, cfg); err == nil {
		t.Fatal("expected probe error")
	}

	dir := t.TempDir()
	st, err := OpenStore(filepath.Join(dir, "var", "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := st.DB.Exec("INSERT INTO jobs(key,payload,status,attempts,next,expires,last_error) VALUES('k1','{}','failed',1,1,1,'boom')"); err != nil {
		t.Fatal(err)
	}
	n, err := st.ReplayFailedJobs("", time.Now(), 0)
	if err != nil || n != 1 {
		t.Fatalf("ReplayFailedJobs: %d %v", n, err)
	}
	if secondarySubscriptionID("", 42) == "" || secondarySubscriptionID(strings.Repeat("a", 80), 42) == "" {
		t.Fatal("secondarySubscriptionID")
	}

	ok := func(string) error { return nil }
	boom := errors.New("boom")
	if err := Switch("local", "local", SwitchOps{Health: ok}); err != nil {
		t.Fatal(err)
	}
	if err := Switch("local", "cloud", SwitchOps{Preflight: func(string) error { return boom }}); err == nil {
		t.Fatal("expected preflight error")
	}
	failStart := SwitchOps{
		Preflight: ok, Stop: ok, Assert: ok, Transfer: func(string, string) error { return nil },
		Active: ok, Start: func(s string) error {
			if s == "cloud" {
				return boom
			}
			return nil
		}, Health: ok,
	}
	if err := Switch("local", "cloud", failStart); err == nil {
		t.Fatal("expected switch failure restored")
	}
}

func TestPostgresActiveLiveSessionStub(t *testing.T) {
	s := newStubPostgresStore(t, []pgStubStep{
		{match: "FROM lm_observations", rows: [][]driver.Value{{int64(100), int64(1), "2027-01-01 10:00:00", "100:s", int64(5)}}},
		{match: "FROM lm_observations", rows: nil},
		{err: errors.New("boom")},
	})
	ls, err := s.ActiveLiveSession()
	if err != nil || !ls.Live || ls.RoomID != 100 {
		t.Fatalf("ActiveLiveSession: %+v %v", ls, err)
	}
	if ls, err := s.ActiveLiveSession(); err != nil || ls.Live {
		t.Fatalf("empty ActiveLiveSession: %+v %v", ls, err)
	}
	if _, err := s.ActiveLiveSession(); err == nil {
		t.Fatal("expected error")
	}
}
