package monitor

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestDeploymentHelpersAndStateExportImport(t *testing.T) {
	if p, err := servicePath("local"); err != nil || !strings.Contains(p, Label) {
		t.Fatalf("servicePath local: %s %v", p, err)
	}
	if p, err := servicePath("cloud"); err != nil || !strings.Contains(p, Unit) {
		t.Fatalf("servicePath cloud: %s %v", p, err)
	}
	if target() == "" {
		t.Fatal("empty target")
	}
	if runtime.GOOS == "darwin" {
		if err := platform("local"); err != nil {
			t.Fatalf("expected darwin local ok: %v", err)
		}
		if err := platform("cloud"); err == nil {
			t.Fatal("expected darwin cloud error")
		}
	}

	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "config.yaml"), []byte(testBaselineConfigYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	// SetActive to cloud then back to local
	if err := SetActive(root, "cloud"); err != nil {
		t.Fatalf("SetActive cloud: %v", err)
	}
	c, err := Load(root)
	if err != nil || c.Deployment.Active != "cloud" {
		t.Fatalf("expected cloud active: %+v %v", c.Deployment, err)
	}
	if err := SetActive(root, "local"); err != nil {
		t.Fatalf("SetActive local: %v", err)
	}
	if err := SetActive(root, "invalid"); err == nil {
		t.Fatal("expected error for invalid side")
	}

	// Export -> Import roundtrip
	db, err := OpenStore(filepath.Join(root, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Observe(Observation{RoomID: 1616, Live: true, Start: "s1", At: time.Now().UnixMilli()}, false, 30); err != nil {
		t.Fatal(err)
	}
	db.Close()
	exported, err := Export(root)
	if err != nil || exported == "" {
		t.Fatalf("Export failed: %v", err)
	}
	dest := t.TempDir()
	if err := os.WriteFile(filepath.Join(dest, "config.yaml"), []byte(testBaselineConfigYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Import(dest, exported); err != nil {
		t.Fatalf("Import failed: %v", err)
	}
	destDB, err := OpenStore(filepath.Join(dest, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	counts, err := destDB.Counts()
	destDB.Close()
	if err != nil || counts["pending"] != 1 {
		t.Fatalf("expected 1 imported job, got %v %v", counts, err)
	}
}

func TestCLIAdditionalCommandsAndErrorPaths(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "config.yaml"), []byte(testBaselineConfigYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FEISHU_WEBHOOK", "https://open.feishu.cn/open-apis/bot/v2/hook/fake")
	t.Setenv("FEISHU_WEBHOOK_SECRET", "test-secret")

	// set-active via CLI
	if err := CLI(context.Background(), Options{Root: root, Args: []string{"set-active", "cloud"}}); err != nil {
		t.Fatalf("cli set-active cloud: %v", err)
	}
	if err := CLI(context.Background(), Options{Root: root, Args: []string{"set-active", "local"}}); err != nil {
		t.Fatalf("cli set-active local: %v", err)
	}
	// platform-check (sqlite)
	if err := CLI(context.Background(), Options{Root: root, Args: []string{"platform-check"}}); err != nil {
		t.Fatalf("cli platform-check: %v", err)
	}
	// platform-migrate on sqlite returns error
	if err := CLI(context.Background(), Options{Root: root, Args: []string{"platform-migrate"}}); err == nil {
		t.Fatal("expected platform-migrate error on sqlite")
	}
	// dlq invalid options
	for _, args := range [][]string{
		{"dlq", "unknown"},
		{"dlq", "list", "--limit"},
		{"dlq", "replay", "--key"},
		{"dlq", "list", "--bogus"},
	} {
		if err := CLI(context.Background(), Options{Root: root, Args: args}); err == nil {
			t.Fatalf("expected error for args %v", args)
		}
	}
	// cliProbe & cliTestNotification with mock HTTP
	c, err := Load(root)
	if err != nil {
		t.Fatal(err)
	}
	h := mockHTTP(func(r *http.Request) (*http.Response, error) {
		if strings.Contains(r.URL.Host, "feishu") {
			return response(`{"code":0,"msg":"ok"}`, 200), nil
		}
		return response(`{"code":0,"data":{"room_id":1616,"live_status":0,"title":"t","uid":1}}`, 200), nil
	})
	if err := cliProbe(context.Background(), c, h); err != nil {
		t.Fatalf("cliProbe: %v", err)
	}
	if err := cliTestNotification(context.Background(), c, h); err != nil {
		t.Fatalf("cliTestNotification: %v", err)
	}
}

func TestRedactHandlerWithGroupAndBoundedLogWriter(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger(&buf).WithGroup("req").With("token", "secret-val")
	logger.Info("hello", "webhook", "https://open.feishu.cn/open-apis/bot/v2/hook/abc123")
	out := buf.String()
	if strings.Contains(out, "secret-val") || strings.Contains(out, "abc123") {
		t.Fatalf("secret leaked in grouped log: %s", out)
	}
	// noopObserver Report & observedNotifier Send
	noopObserver{}.Report(Status{})
	obs := observedNotifier{
		Notifier: testNotifier(func(context.Context, string, string) error { return nil }),
		observer: noopObserver{},
	}
	if err := obs.Send(context.Background(), "hi", "k"); err != nil {
		t.Fatalf("observedNotifier Send: %v", err)
	}
	_ = slog.LevelInfo
}
