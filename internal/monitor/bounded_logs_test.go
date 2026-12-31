package monitor

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestLogLimitsAndArchives(t *testing.T) {
	file := filepath.Join(t.TempDir(), "events.log")
	r := LogRotator{MaxSize: 64 * 1024, MaxBackups: LogMaxBackups, MaxAge: LogMaxAge}
	if e := os.WriteFile(file, make([]byte, 96*1024), 0o600); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 40; i++ {
		if e := r.Append(file, bytes.Repeat([]byte{'a'}, 16*1024)); e != nil {
			t.Fatal(e)
		}
	}
	if e := r.Append(file, []byte("TAIL_MARKER")); e != nil {
		t.Fatal(e)
	}
	tail, e := os.ReadFile(file)
	if e != nil || !bytes.HasSuffix(tail, []byte("TAIL_MARKER")) {
		t.Fatal(e)
	}
	if _, e = os.Stat(file + ".5"); e != nil {
		t.Fatalf("expected .5 backup: %v", e)
	}
	if _, e = os.Stat(file + ".6"); !os.IsNotExist(e) {
		t.Fatal("too many archives: .6 should not exist")
	}
	entries, _ := os.ReadDir(filepath.Dir(file))
	for _, entry := range entries {
		s, e := entry.Info()
		if e != nil || s.Size() > r.MaxSize {
			t.Fatal(s, e)
		}
	}
}

func TestLogRotatorPrunesExpiredBackups(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	r := LogRotator{
		MaxSize:    1024,
		MaxBackups: 5,
		MaxAge:     14 * 24 * time.Hour,
		Now:        func() time.Time { return now },
	}
	for _, name := range []string{"events.log", "error.log", "service.log"} {
		file := filepath.Join(dir, name)
		recent := file + ".1"
		expired := file + ".2"
		if err := os.WriteFile(recent, []byte("recent"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(expired, []byte("expired"), 0o600); err != nil {
			t.Fatal(err)
		}
		recentTime := now.Add(-13 * 24 * time.Hour)
		expiredTime := now.Add(-15 * 24 * time.Hour)
		if err := os.Chtimes(recent, recentTime, recentTime); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(expired, expiredTime, expiredTime); err != nil {
			t.Fatal(err)
		}
		if err := r.Append(file, []byte("hello\n")); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(recent); err != nil {
			t.Fatalf("%s: expected recent backup to remain: %v", name, err)
		}
		if _, err := os.Stat(expired); !os.IsNotExist(err) {
			t.Fatalf("%s: expected >14d backup to be pruned", name)
		}
	}
}

func TestLogRotatorConcurrentAppends(t *testing.T) {
	file := filepath.Join(t.TempDir(), "events.log")
	r := LogRotator{MaxSize: 4096, MaxBackups: 5, MaxAge: LogMaxAge}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			line := fmt.Sprintf("worker-%d-log-line-payload-0123456789\n", id)
			for i := 0; i < 60; i++ {
				if err := r.Append(file, []byte(line)); err != nil {
					t.Errorf("append failed: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	if _, err := os.Stat(file); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(file + ".6"); !os.IsNotExist(err) {
		t.Fatal("unexpected .6 backup under concurrent writes")
	}
}

func TestDefaultLogRotationConstants(t *testing.T) {
	if LogLimit != 10*1024*1024 {
		t.Fatalf("LogLimit = %d, want 10MB", LogLimit)
	}
	if LogMaxBackups != 5 {
		t.Fatalf("LogMaxBackups = %d, want 5", LogMaxBackups)
	}
	if LogMaxAge != 14*24*time.Hour {
		t.Fatalf("LogMaxAge = %v, want 14d", LogMaxAge)
	}
}

func TestCaptureManagedDescriptors(t *testing.T) {
	if root := os.Getenv("MONITOR_LOG_TEST_ROOT"); root != "" {
		cached := os.Stdout
		restore, e := CaptureManagedLogs(root)
		if e != nil {
			t.Fatal(e)
		}
		fmt.Fprintln(cached, "CACHED_STDOUT")
		fmt.Fprintln(os.Stderr, "CAPTURED_STDERR")
		restore()
		fmt.Println("RESTORED_OUTPUT")
		return
	}
	root := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCaptureManagedDescriptors$")
	cmd.Env = append(os.Environ(), "MONITOR_LOG_TEST_ROOT="+root)
	out, e := cmd.CombinedOutput()
	if e != nil || !strings.Contains(string(out), "RESTORED_OUTPUT") || strings.Contains(string(out), "CACHED_STDOUT") {
		t.Fatal(string(out), e)
	}
	service, e := os.ReadFile(filepath.Join(root, "var/service.log"))
	if e != nil || !bytes.Contains(service, []byte("CACHED_STDOUT")) {
		t.Fatal(string(service), e)
	}
	errors, e := os.ReadFile(filepath.Join(root, "var/error.log"))
	if e != nil || !bytes.Contains(errors, []byte("CAPTURED_STDERR")) {
		t.Fatal(string(errors), e)
	}
}
