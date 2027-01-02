package monitor

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestConfigFileOverrideAndEnvEdges(t *testing.T) {
	root := t.TempDir()
	src, err := os.ReadFile("config.go")
	if err != nil {
		t.Fatal(err)
	}
	_ = src
	cfg, err := os.ReadFile(filepath.Join("..", "..", "config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "staging.yaml"), cfg, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("APP_ENV", "prod")
	t.Setenv("CONFIG_FILE", "staging.yaml")
	if _, err := Load(root); err != nil {
		t.Fatalf("relative CONFIG_FILE failed: %v", err)
	}
	abs := filepath.Join(root, "staging.yaml")
	t.Setenv("CONFIG_FILE", abs)
	if _, err := Load(root); err != nil {
		t.Fatalf("absolute CONFIG_FILE failed: %v", err)
	}
	t.Setenv("CONFIG_FILE", "")

	// .env permission and syntax errors
	envRoot := t.TempDir()
	envPath := filepath.Join(envRoot, ".env")
	if err := os.WriteFile(envPath, []byte("A=1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := LoadEnv(envRoot); err == nil {
		t.Fatal("expected .env permission error")
	}
	if err := os.Chmod(envPath, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(envPath, []byte("# comment\n\nNOEQUALS\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := LoadEnv(envRoot); err == nil {
		t.Fatal("expected invalid .env assignment")
	}
	if err := os.WriteFile(envPath, []byte("export LM_TEST_ENV_EDGE=\"v\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LM_TEST_ENV_EDGE", "")
	_ = os.Unsetenv("LM_TEST_ENV_EDGE")
	if err := LoadEnv(envRoot); err != nil {
		t.Fatalf("LoadEnv failed: %v", err)
	}
	if os.Getenv("LM_TEST_ENV_EDGE") != "v" {
		t.Fatalf("expected env loaded, got %q", os.Getenv("LM_TEST_ENV_EDGE"))
	}
	_ = os.Unsetenv("LM_TEST_ENV_EDGE")

	// Schedule validation errors
	c := testConfig(t)
	c.Schedule.Start = "bad"
	if err := c.validateSchedule(); err == nil {
		t.Fatal("expected invalid start")
	}
	c = testConfig(t)
	c.Schedule.End = "bad"
	if err := c.validateSchedule(); err == nil {
		t.Fatal("expected invalid end")
	}
	c = testConfig(t)
	c.Schedule.Weekdays = nil
	if err := c.validateSchedule(); err == nil {
		t.Fatal("expected empty weekdays")
	}
	c = testConfig(t)
	c.Schedule.Weekdays = []int{9}
	if err := c.validateSchedule(); err == nil {
		t.Fatal("expected weekday range error")
	}

	// InWindow invalid timezone / times
	c = testConfig(t)
	c.Schedule.Timezone = "Not/AZone"
	if c.InWindow(time.Now()) {
		t.Fatal("invalid timezone should be outside window")
	}
	c = testConfig(t)
	c.Schedule.Start = "bad"
	if c.InWindow(time.Now()) {
		t.Fatal("invalid start should be outside window")
	}
	c = testConfig(t)
	c.Schedule.End = "bad"
	if c.InWindow(time.Now()) {
		t.Fatal("invalid end should be outside window")
	}

	if Backoff(0, 5) <= 0 || Backoff(99, 5) <= 0 {
		t.Fatal("backoff bounds")
	}
	var tc TranscriptConfig
	t.Setenv("TRANSCRIPT_TARGET", "ip://127.0.0.1:1")
	if tc.target() != "ip://127.0.0.1:1" {
		t.Fatal("env transcript target")
	}
	t.Setenv("TRANSCRIPT_TARGET", "")
	if tc.target() == "" {
		t.Fatal("default transcript target")
	}
	c = testConfig(t)
	c.Notification.Format = "text"
	if c.NotificationFormat() != "text" || c.CardNotifications() {
		t.Fatal("text format")
	}
	no := false
	c.Notification.NotifyLiveEnd = &no
	if c.LiveEndEnabled() {
		t.Fatal("live end disabled")
	}
	_ = c.StartupSummary()
}
