package monitor

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCLIOverrideSwitchAndOfficialAuth(t *testing.T) {
	ctx := context.Background()
	if _, err := ParseOptions([]string{"--root"}); err == nil {
		t.Fatal("expected missing option value")
	}
	dir := t.TempDir()
	writeCLIConfig(t, dir, "")
	if err := CLI(ctx, Options{Root: dir, Args: []string{"override", "status"}}); err != nil {
		t.Fatalf("override status: %v", err)
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"override", "set", "--duration", "1h", "--reason", "coverage"}}); err != nil {
		t.Fatalf("override set: %v", err)
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"override", "clear"}}); err != nil {
		t.Fatalf("override clear: %v", err)
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"switch", "nowhere"}}); err == nil {
		t.Fatal("expected invalid switch target")
	}
	st, err := OpenStore(filepath.Join(dir, "var", "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	_ = st.Close()
	backup := filepath.Join(dir, "backup.sqlite")
	if err := CLI(ctx, Options{Root: dir, Args: []string{"backup", backup}}); err != nil {
		t.Fatalf("backup: %v", err)
	}

	official := t.TempDir()
	writeCLIConfig(t, official, "")
	raw, err := os.ReadFile(filepath.Join(official, "config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	text = text[:indexOf(text, "mode: polling")] + "mode: official\n  official:\n    app_id_env: TEST_OFF_APP\n    access_key_id_env: TEST_OFF_KEY\n    access_key_secret_env: TEST_OFF_SECRET\n    anchor_code_env: TEST_OFF_ANCHOR\n" + text[indexOf(text, "mode: polling")+len("mode: polling"):]
	if err := os.WriteFile(filepath.Join(official, "config.yaml"), []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_OFF_APP", "123")
	t.Setenv("TEST_OFF_KEY", "key")
	t.Setenv("TEST_OFF_SECRET", "secret")
	t.Setenv("TEST_OFF_ANCHOR", "anchor")
	stubDefaultTransport(t, false)
	if err := CLI(ctx, Options{Root: official, Probe: true, OfficialAuth: true, Args: []string{"check-config"}}); err == nil {
		t.Fatal("expected official auth failure")
	}
	if _, err := PrepareRun(ctx, Options{Root: dir}); err != nil {
		t.Fatalf("PrepareRun: %v", err)
	}
}

func TestOpenWorkerResourcesRedisCacheAndRun(t *testing.T) {
	srv := startMiniRESP(t)
	dir := t.TempDir()
	writeCLIConfig(t, dir, "platform:\n  cache: redis\n  redis:\n    url_env: TEST_WORKER_REDIS\n")
	t.Setenv("TEST_WORKER_REDIS", srv.url())
	c, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	h := NewHTTP()
	defer h.Client.CloseIdleConnections()
	res, err := openWorkerResources(context.Background(), dir, c, h, Dependencies{})
	if err != nil {
		t.Fatalf("openWorkerResources redis: %v", err)
	}
	res.cleanup()

	bad := c
	t.Setenv("TEST_WORKER_REDIS", "redis://127.0.0.1:1/0")
	if _, err := openWorkerResources(context.Background(), dir, bad, h, Dependencies{}); err == nil {
		t.Fatal("expected redis cache open error")
	}

	t.Setenv("TEST_WORKER_REDIS", srv.url())
	stubDefaultTransport(t, false)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := RunWithDependencies(ctx, dir, c, h, Dependencies{}); err != nil {
		t.Fatalf("canceled run: %v", err)
	}
}

func TestPlatformCheckRedisCache(t *testing.T) {
	srv := startMiniRESP(t)
	dir := t.TempDir()
	writeCLIConfig(t, dir, "platform:\n  cache: redis\n  redis:\n    url_env: TEST_CHECK_REDIS\n")
	t.Setenv("TEST_CHECK_REDIS", srv.url())
	if err := CLI(context.Background(), Options{Root: dir, Args: []string{"platform-check"}}); err != nil {
		t.Fatalf("platform-check redis: %v", err)
	}
	t.Setenv("TEST_CHECK_REDIS", "redis://127.0.0.1:1/0")
	if err := CLI(context.Background(), Options{Root: dir, Args: []string{"platform-check"}}); err == nil {
		t.Fatal("expected redis cache check error")
	}
	_ = time.Second
}

func TestCLIImportConfigBranches(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	writeCLIConfig(t, dir, "")
	withFakeStdin(t, "::: not yaml", func() {
		if err := CLI(ctx, Options{Root: dir, Args: []string{"check-import-config"}}); err == nil {
			t.Fatal("expected invalid incoming YAML")
		}
	})
	raw, err := os.ReadFile(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	withFakeStdin(t, string(raw), func() {
		if err := CLI(ctx, Options{Root: dir, Args: []string{"check-import-config"}}); err != nil {
			t.Fatalf("check-import-config: %v", err)
		}
	})
	stubDefaultTransport(t, false)
	withFakeStdin(t, string(raw), func() {
		if err := CLI(ctx, Options{Root: dir, Probe: true, Args: []string{"check-import-config"}}); err != nil {
			t.Fatalf("check-import-config probe: %v", err)
		}
	})
}

func TestCLIConfigImportWritesStoppedRoot(t *testing.T) {
	dir := t.TempDir()
	writeCLIConfig(t, dir, "")
	raw, err := os.ReadFile(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	withFakeStdin(t, string(raw), func() {
		if err := CLI(context.Background(), Options{Root: dir, Args: []string{"config-import"}}); err != nil {
			t.Fatalf("config-import: %v", err)
		}
	})
}

func TestSmallFormattingAndBackupErrors(t *testing.T) {
	if formatLiveDuration(-time.Second) != "" {
		t.Fatal("negative duration")
	}
	if formatLiveDuration(2*time.Hour) != "2 小时" {
		t.Fatalf("hours: %q", formatLiveDuration(2*time.Hour))
	}
	if formatLiveDuration(90*time.Minute) != "1 小时 30 分钟" {
		t.Fatalf("hours minutes: %q", formatLiveDuration(90*time.Minute))
	}
	if got := clip(stringsRepeat("字", 8), 3); got == "" {
		t.Fatal("clip")
	}
	if err := snapshotSQLite(context.Background(), "missing.sqlite", "relative.sqlite"); err == nil {
		t.Fatal("expected relative destination error")
	}
	if err := RestoreSQLite(context.Background(), t.TempDir(), "relative.sqlite"); err == nil {
		t.Fatal("expected relative restore source")
	}
	deps := defaultDependencies(Config{}, NewHTTP())
	if _, err := deps.OpenQueue(Config{}, nil); err == nil {
		t.Fatal("expected streams repository error")
	}
}

func stringsRepeat(s string, n int) string {
	out := ""
	for i := 0; i < n; i++ {
		out += s
	}
	return out
}
