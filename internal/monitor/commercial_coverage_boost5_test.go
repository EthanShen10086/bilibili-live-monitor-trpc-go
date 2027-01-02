package monitor

import (
	"context"
	"encoding/base64"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestDeploySwitchAndCloudLoadedWithFakeBins(t *testing.T) {
	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)
	root := t.TempDir()
	_ = os.MkdirAll(filepath.Join(root, "var"), 0o700)
	t.Setenv("TEST_SW_WH", "https://open.feishu.cn/open-apis/bot/v2/hook/test-sw")
	t.Setenv("TEST_SW_SEC", "sec")
	cfgYAML := "subscription:\n  room_id: 1616\ndetector:\n  mode: polling\n  polling:\n    interval_minutes: 1\n    notified_live_interval_minutes: 5\n    timeout_seconds: 5\nschedule:\n  timezone: Asia/Shanghai\n  weekdays: [1, 2, 3, 4, 5, 6, 7]\n  start: '00:00'\n  end: '24:00'\nnotification:\n  mode: feishu_group\n  pending_ttl_minutes: 30\n  group:\n    webhook_env: TEST_SW_WH\n    secret_env: TEST_SW_SEC\ndeployment:\n  active: local\n  local:\n    confirm_each_boot: true\n  cloud:\n    ssh_host: dummy-host\n    install_dir: /opt/dummy\nplatform:\n  storage: sqlite\n  cache: memory\n  queue: database\n  role: both\n"
	if err := os.WriteFile(filepath.Join(root, "config.yaml"), []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	// Create valid SQLite DB so Export works
	db, err := OpenStore(filepath.Join(root, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	snapBytes, _ := os.ReadFile(filepath.Join(root, "var/state.sqlite"))
	snapB64 := base64.StdEncoding.EncodeToString(snapBytes)

	binDir := t.TempDir()
	// Fake systemctl for Loaded("cloud")
	if err := os.WriteFile(filepath.Join(binDir, "systemctl"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	// Fake launchctl
	if err := os.WriteFile(filepath.Join(binDir, "launchctl"), []byte("#!/bin/sh\nif [ \"$1\" = \"print\" ]; then exit 1; fi\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	// Fake ssh that handles state-export and all other commands
	sshScript := "#!/bin/sh\ncase \"$*\" in\n  *state-export*) echo '" + snapB64 + "'; exit 0 ;;\n  *) echo ok; exit 0 ;;\nesac\n"
	if err := os.WriteFile(filepath.Join(binDir, "ssh"), []byte(sshScript), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

	ctx := context.Background()
	if !Loaded(ctx, "cloud") {
		t.Fatal("expected fake systemctl Loaded(cloud) == true")
	}

	c, err := Load(root)
	if err != nil {
		t.Fatal(err)
	}

	// DeploySwitch cloud -> local when boot is not approved -> hits L456-462
	cCloud := c
	cCloud.Deployment.Active = "cloud"
	if err := DeploySwitch(ctx, root, cCloud, "local"); err == nil || !strings.Contains(err.Error(), "confirm") {
		t.Fatalf("expected unconfirmed boot error, got %v", err)
	}

	// DeploySwitch local -> cloud with fake ssh & launchctl (on darwin)
	if runtime.GOOS == "darwin" {
		// Install plist so Service("local", "stop") passes
		_ = Service(ctx, root, "local", "install")
		if err := DeploySwitch(ctx, root, c, "cloud"); err != nil {
			t.Fatalf("DeploySwitch local->cloud failed: %v", err)
		}
	}

	// PrepareRun: wrong side, missing creds, and confirm_each_boot approved
	if _, err := PrepareRun(ctx, Options{Root: root, Managed: "local"}); err == nil {
		t.Fatal("expected PrepareRun error when active != managed")
	}
	if runtime.GOOS == "darwin" {
		if err := Confirm(root); err != nil {
			t.Fatalf("Confirm failed: %v", err)
		}
		// Restore active: local in config.yaml
		_ = SetActive(root, "local")
		if _, err := PrepareRun(ctx, Options{Root: root, Managed: "local"}); err != nil {
			t.Fatalf("PrepareRun with approved boot failed: %v", err)
		}
	}
}

func TestCLIBackupRestoreCheckConfigAndImportConfig(t *testing.T) {
	root := t.TempDir()
	_ = os.MkdirAll(filepath.Join(root, "var"), 0o700)
	t.Setenv("TEST_BR_WH", "https://open.feishu.cn/open-apis/bot/v2/hook/test-br")
	t.Setenv("TEST_BR_SEC", "sec")
	cfgYAML := "subscription:\n  room_id: 1616\ndetector:\n  mode: polling\n  polling:\n    interval_minutes: 1\n    notified_live_interval_minutes: 5\n    timeout_seconds: 5\nschedule:\n  timezone: Asia/Shanghai\n  weekdays: [1, 2, 3, 4, 5, 6, 7]\n  start: '00:00'\n  end: '24:00'\nnotification:\n  mode: feishu_group\n  pending_ttl_minutes: 30\n  group:\n    webhook_env: TEST_BR_WH\n    secret_env: TEST_BR_SEC\ndeployment:\n  active: local\nplatform:\n  storage: sqlite\n  cache: memory\n  queue: database\n  role: both\n"
	if err := os.WriteFile(filepath.Join(root, "config.yaml"), []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	db, err := OpenStore(filepath.Join(root, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	// Exercise Observe with empty start time, IsSent, CleanupHistory, NextCleanupAt(0)
	now := time.Now()
	if _, err := db.Observe(Observation{RoomID: 1616, Live: true, Start: "", At: now.UnixMilli(), Title: "no-start"}, false, 30); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Observe(Observation{RoomID: 1616, Live: false, At: now.Add(time.Minute).UnixMilli(), NotifyEnd: true, StaleAfterMs: 600000}, false, 30); err != nil {
		t.Fatal(err)
	}
	if sent, err := db.IsSent("missing-key"); err != nil || sent {
		t.Fatalf("expected IsSent=false, got %v %v", sent, err)
	}
	if _, err := db.CleanupHistory(0, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.NextCleanupAt(0, now); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	ctx := context.Background()
	// CLI check-config
	if err := CLI(ctx, Options{Root: root, Args: []string{"check-config"}}); err != nil {
		t.Fatalf("CLI check-config failed: %v", err)
	}
	// CLI backup & restore into fresh target root
	backupPath := filepath.Join(t.TempDir(), "snap.sqlite")
	if err := CLI(ctx, Options{Root: root, Args: []string{"backup", backupPath}}); err != nil {
		t.Fatalf("CLI backup failed: %v", err)
	}
	targetRoot := t.TempDir()
	_ = os.MkdirAll(filepath.Join(targetRoot, "var"), 0o700)
	if err := os.WriteFile(filepath.Join(targetRoot, "config.yaml"), []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := CLI(ctx, Options{Root: targetRoot, Args: []string{"restore", backupPath}}); err != nil {
		t.Fatalf("CLI restore failed: %v", err)
	}
	// CLI restore error when missing arg
	if err := CLI(ctx, Options{Root: targetRoot, Args: []string{"restore"}}); err == nil {
		t.Fatal("expected restore usage error")
	}
	// CLI backup error when missing arg
	if err := CLI(ctx, Options{Root: root, Args: []string{"backup"}}); err == nil {
		t.Fatal("expected backup usage error")
	}
	// AtomicJSON marshal error
	if err := AtomicJSON(filepath.Join(root, "var/bad.json"), make(chan int)); err == nil {
		t.Fatal("expected marshal error for chan")
	}
	// Print marshal error
	if err := Print(make(chan int)); err == nil {
		t.Fatal("expected Print marshal error for chan")
	}
	// ReadApproval corrupt JSON
	_ = os.WriteFile(filepath.Join(root, "var/boot-approval.json"), []byte("{bad"), 0o600)
	if a := ReadApproval(root); a.Decision != "" {
		t.Fatalf("expected empty approval on corrupt JSON, got %+v", a)
	}
	// ParseOptions flags
	opts, err := ParseOptions([]string{"--root", root, "--side", "local", "--managed", "local", "--probe", "--official-auth", "check-config"})
	if err != nil || !opts.Probe || !opts.OfficialAuth || opts.Side != "local" || opts.Managed != "local" {
		t.Fatalf("unexpected ParseOptions: %+v err=%v", opts, err)
	}
}
