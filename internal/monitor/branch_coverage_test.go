package monitor

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestSwitchFailureBranches(t *testing.T) {
	boom := errors.New("boom")
	ok := func(string) error { return nil }
	ok2 := func(string, string) error { return nil }
	base := SwitchOps{Preflight: ok, Stop: ok, Assert: ok, Transfer: ok2, Active: ok, Start: ok, Health: ok}

	if err := Switch("local", "local", SwitchOps{Health: ok}); err != nil {
		t.Fatal(err)
	}
	o := base
	o.Preflight = func(string) error { return boom }
	if err := Switch("local", "cloud", o); err == nil {
		t.Fatal("expected preflight error")
	}
	o = base
	o.Stop = func(side string) error {
		if side == "cloud" {
			return boom
		}
		return nil
	}
	if err := Switch("local", "cloud", o); err == nil {
		t.Fatal("expected target stop error")
	}
	o = base
	o.Assert = func(side string) error {
		if side == "cloud" {
			return boom
		}
		return nil
	}
	if err := Switch("local", "cloud", o); err == nil {
		t.Fatal("expected target assert error")
	}
	o = base
	o.Stop = func(side string) error {
		if side == "local" {
			return boom
		}
		return nil
	}
	if err := Switch("local", "cloud", o); err == nil {
		t.Fatal("expected source stop error")
	}
	o = base
	o.Assert = func(side string) error {
		if side == "local" {
			return boom
		}
		return nil
	}
	if err := Switch("local", "cloud", o); err == nil {
		t.Fatal("expected source assert error")
	}
	o = base
	o.Transfer = func(string, string) error { return boom }
	if err := Switch("local", "cloud", o); err == nil {
		t.Fatal("expected transfer rollback")
	}
	o = base
	o.Active = func(side string) error {
		if side == "cloud" {
			return boom
		}
		return nil
	}
	if err := Switch("local", "cloud", o); err == nil {
		t.Fatal("expected active rollback")
	}
	o = base
	o.Start = func(side string) error {
		if side == "cloud" {
			return boom
		}
		return nil
	}
	if err := Switch("local", "cloud", o); err == nil {
		t.Fatal("expected start rollback")
	}
	stops := 0
	o = base
	o.Health = func(side string) error {
		if side == "cloud" {
			return boom
		}
		return nil
	}
	o.Stop = func(string) error {
		stops++
		if stops > 2 {
			return boom
		}
		return nil
	}
	if err := Switch("local", "cloud", o); err == nil {
		t.Fatal("expected rollback refused")
	}
	o = base
	o.Start = func(side string) error {
		if side == "cloud" {
			return boom
		}
		return nil
	}
	o.Transfer = func(from, to string) error {
		if from == "cloud" {
			return boom
		}
		return nil
	}
	if err := Switch("local", "cloud", o); err == nil {
		t.Fatal("expected return transfer failure")
	}
	o = base
	o.Health = func(side string) error {
		if side == "cloud" {
			return boom
		}
		return nil
	}
	o.Active = func(side string) error {
		if side == "local" {
			return boom
		}
		return nil
	}
	if err := Switch("local", "cloud", o); err == nil {
		t.Fatal("expected source recovery failure")
	}
}

func TestHealthAndAssertStoppedBranches(t *testing.T) {
	ctx := context.Background()
	side := nativeSide()
	home := t.TempDir()
	binDir := t.TempDir()
	root := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))
	loaded := filepath.Join(root, "loaded")
	writeFakeBin(t, binDir, "launchctl", "case \"$1\" in\n  print) [ -f "+loaded+" ] && exit 0 || exit 1 ;;\n  *) exit 0 ;;\nesac")
	writeFakeBin(t, binDir, "systemctl", "case \"$2\" in\n  is-active) [ -f "+loaded+" ] && exit 0 || exit 1 ;;\n  *) exit 0 ;;\nesac")
	if err := os.WriteFile(loaded, []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "var"), 0o700); err != nil {
		t.Fatal(err)
	}
	host, _ := os.Hostname()
	now := time.Now().UnixMilli()
	if err := AtomicJSON(filepath.Join(root, "var", "status.json"), Status{Running: true, Host: host, PID: os.Getpid(), State: "healthy", Updated: now, Progress: now}); err != nil {
		t.Fatal(err)
	}
	if err := Health(ctx, root, side); err == nil {
		t.Fatal("expected stale status without instance lock")
	}
	if err := AssertStopped(root); err == nil {
		t.Fatal("expected running process rejection")
	}
	if err := os.WriteFile(filepath.Join(root, "var", "status.json"), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := AssertStopped(root); err == nil {
		t.Fatal("expected unreadable status rejection")
	}
	if err := Service(ctx, root, side, "assert-stopped"); err == nil {
		t.Fatal("expected assert-stopped while loaded")
	}
	if runtime.GOOS == "darwin" {
		if err := Service(ctx, root, "cloud", "health"); err == nil {
			t.Fatal("expected platform mismatch")
		}
	}
}

func TestRuntimeAtomicAndEventErrors(t *testing.T) {
	dir := t.TempDir()
	blocker := filepath.Join(dir, "file")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Atomic(filepath.Join(blocker, "child"), []byte("y")); err == nil {
		t.Fatal("expected mkdir error")
	}
	if err := AtomicJSON(filepath.Join(blocker, "child.json"), map[string]int{"a": 1}); err == nil {
		t.Fatal("expected atomic json error")
	}
	target := filepath.Join(dir, "as-dir")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := Atomic(target, []byte("z")); err == nil {
		t.Fatal("expected rename onto directory error")
	}
	Event(dir, "bad", make(chan int))
	if _, err := Lock(filepath.Join(blocker, "root"), "instance"); err == nil {
		t.Fatal("expected lock mkdir error")
	}
}

func TestCLIPlatformErrorBranches(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	writeCLIConfig(t, dir, "")
	if err := CLI(ctx, Options{Root: dir, Args: []string{"platform-migrate"}}); err == nil {
		t.Fatal("expected sqlite platform-migrate rejection")
	}
	if err := CLI(ctx, Options{Root: dir, Args: []string{"no-such-command"}}); err == nil {
		t.Fatal("expected unknown command")
	}
	pg := t.TempDir()
	writeCLIConfig(t, pg, "platform:\n  storage: postgres\n  subscription_id: sub-1\n  postgres:\n    dsn_env: TEST_COV_PG_DSN\n")
	raw, _ := os.ReadFile(filepath.Join(pg, "config.yaml"))
	if nativeSide() == "local" {
		raw = []byte(string(raw))
	}
	text := string(raw)
	text = replaceActive(text, "cloud")
	if err := os.WriteFile(filepath.Join(pg, "config.yaml"), []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_COV_PG_DSN", "")
	if err := CLI(ctx, Options{Root: pg, Args: []string{"platform-migrate"}}); err == nil {
		t.Fatal("expected missing dsn")
	}
	if err := CLI(ctx, Options{Root: pg, Args: []string{"backup", filepath.Join(pg, "b.sqlite")}}); err == nil {
		t.Fatal("expected postgres backup rejection")
	}
	if err := CLI(ctx, Options{Root: pg, Args: []string{"restore", filepath.Join(pg, "b.sqlite")}}); err == nil {
		t.Fatal("expected postgres restore rejection")
	}
	if err := CLI(ctx, Options{Root: pg, Args: []string{"platform-import-sqlite"}}); err == nil {
		t.Fatal("expected import usage error")
	}
	t.Setenv("TEST_COV_PG_DSN", "postgres://u:p@127.0.0.1:1/db?connect_timeout=1")
	short, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
	defer cancel()
	if err := CLI(short, Options{Root: pg, Args: []string{"platform-migrate"}}); err == nil {
		t.Fatal("expected unreachable postgres")
	}
	if err := CLI(short, Options{Root: pg, Args: []string{"platform-import-sqlite", pg}}); err == nil {
		t.Fatal("expected import open error")
	}
}

func replaceActive(text, side string) string {
	return stringsReplace(text, "active: local", "active: "+side, "active: cloud", "active: "+side)
}

func stringsReplace(text, a, b, c, d string) string {
	out := text
	out = replaceOnce(out, a, b)
	out = replaceOnce(out, c, d)
	return out
}

func replaceOnce(s, old, new string) string {
	i := indexOf(s, old)
	if i < 0 {
		return s
	}
	return s[:i] + new + s[i+len(old):]
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
