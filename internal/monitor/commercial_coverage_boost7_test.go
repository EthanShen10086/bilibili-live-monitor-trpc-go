package monitor

import (
	"context"
	"database/sql/driver"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestPostgresImportSQLiteAndDeploymentPaths(t *testing.T) {
	ctx := context.Background()

	// 1. ImportSQLite happy path + error paths
	src := t.TempDir()
	_ = os.MkdirAll(filepath.Join(src, "var"), 0o700)
	c := testConfig(t)
	if err := os.WriteFile(filepath.Join(src, "config.yaml"), []byte("subscription:\n  room_id: 1616\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	st, err := OpenStore(filepath.Join(src, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	obs := Observation{RoomID: 1616, At: time.Now().UnixMilli(), Live: true, Start: now.Format(time.RFC3339), Title: "T"}
	if _, err := st.Observe(obs, false, 60); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	// Mismatched room rejected
	wrongCfg := c
	wrongCfg.Subscription.RoomID = 9999
	pgStub := newStubPostgresStore(t, nil)
	if _, err := pgStub.ImportSQLite(ctx, src, wrongCfg); err == nil {
		t.Fatal("expected room mismatch error")
	}

	// Non-empty target rejected
	pgNotEmpty := newStubPostgresStore(t, []pgStubStep{
		{match: "FROM lm_scopes", rows: [][]driver.Value{{false}}},
	})
	if _, err := pgNotEmpty.ImportSQLite(ctx, src, c); err == nil {
		t.Fatal("expected non-empty target error")
	}

	// Happy path ImportSQLite
	pgOK := newStubPostgresStore(t, []pgStubStep{
		{match: "FROM lm_scopes", rows: [][]driver.Value{{true}}},
		{match: "INSERT INTO lm_observations", affected: 1},
		{match: "INSERT INTO lm_jobs", affected: 1},
		{match: "UPDATE lm_scopes", affected: 1},
	})
	n, err := pgOK.ImportSQLite(ctx, src, c)
	if err != nil || n != 1 {
		t.Fatalf("ImportSQLite happy path failed: n=%d err=%v", n, err)
	}

	// Invalid job status in source SQLite rejected
	stBad, err := OpenStore(filepath.Join(src, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = stBad.DB.Exec("UPDATE jobs SET status='bogus'")
	_ = stBad.Close()
	pgBad := newStubPostgresStore(t, []pgStubStep{
		{match: "FROM lm_scopes", rows: [][]driver.Value{{true}}},
		{match: "INSERT INTO lm_observations", affected: 1},
	})
	if _, err := pgBad.ImportSQLite(ctx, src, c); err == nil {
		t.Fatal("expected invalid source job status error")
	}

	// 2. Deployment Doctor / Service / Health / Export / Import edge paths
	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)
	side := "local"
	if runtime.GOOS == "linux" {
		side = "cloud"
	}
	if _, err := Doctor(ctx, side); err == nil {
		t.Fatal("expected Doctor error when service file not installed")
	}
	if err := Service(ctx, src, side, "unknown-action"); err == nil {
		t.Fatal("expected unknown service action error")
	}

	// Stub launchctl/systemctl on PATH for Service install/start/stop/assert-stopped/health
	binDir := t.TempDir()
	if runtime.GOOS == "darwin" {
		script := "#!/bin/sh\nif [ \"$1\" = \"print\" ]; then\n  [ -f \"" + binDir + "/loaded\" ] && echo 'pid = 999999' && exit 0\n  exit 1\nfi\nexit 0\n"
		_ = os.WriteFile(filepath.Join(binDir, "launchctl"), []byte(script), 0o755)
	} else {
		script := "#!/bin/sh\nif [ \"$2\" = \"is-active\" ]; then\n  [ -f \"" + binDir + "/loaded\" ] && exit 0\n  exit 3\nfi\necho yes\nexit 0\n"
		_ = os.WriteFile(filepath.Join(binDir, "systemctl"), []byte(script), 0o755)
		_ = os.WriteFile(filepath.Join(binDir, "loginctl"), []byte("#!/bin/sh\necho yes\nexit 0\n"), 0o755)
	}
	t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

	if err := Service(ctx, src, side, "install"); err != nil {
		t.Fatalf("Service install failed: %v", err)
	}
	if info, err := Doctor(ctx, side); err != nil || info["installed"] != true {
		t.Fatalf("Doctor after install failed: %+v err=%v", info, err)
	}
	if err := Service(ctx, src, side, "start"); err != nil {
		t.Fatalf("Service start failed: %v", err)
	}
	if err := Service(ctx, src, side, "assert-stopped"); err != nil {
		t.Fatalf("Service assert-stopped failed: %v", err)
	}
	if err := Service(ctx, src, side, "stop"); err != nil {
		t.Fatalf("Service stop failed: %v", err)
	}
	// Health fails when not loaded
	if err := Health(ctx, src, side); err == nil {
		t.Fatal("expected Health error when service inactive")
	}
	// Loaded=true but stale status -> Health error
	_ = os.WriteFile(filepath.Join(binDir, "loaded"), []byte("1"), 0o600)
	if err := Service(ctx, src, side, "start"); err != nil {
		t.Fatalf("Service start while loaded failed: %v", err)
	}
	if err := Health(ctx, src, side); err == nil {
		t.Fatal("expected Health error when status missing")
	}
	if err := Service(ctx, src, side, "assert-stopped"); err == nil {
		t.Fatal("expected assert-stopped error while loaded")
	}
	if err := Service(ctx, src, side, "install"); err == nil {
		t.Fatal("expected install error while loaded")
	}
	_ = os.Remove(filepath.Join(binDir, "loaded"))

	// 3. Store CleanupHistory + Observe + Counts + NextWake + Retry + IsSent
	st2, err := OpenStore(filepath.Join(t.TempDir(), "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	old := time.Now().Add(-40 * 24 * time.Hour)
	if _, err := st2.Observe(Observation{RoomID: 1616, At: time.Now().UnixMilli(), Live: true, Start: old.Format(time.RFC3339)}, false, 60); err != nil {
		t.Fatal(err)
	}
	if _, err := st2.Observe(Observation{RoomID: 1616, At: time.Now().UnixMilli(), Live: false}, false, 60); err != nil {
		t.Fatal(err)
	}
	var jobKey string
	if err := st2.DB.QueryRow("SELECT key FROM jobs LIMIT 1").Scan(&jobKey); err != nil {
		t.Fatal(err)
	}
	_, _ = st2.DB.Exec("UPDATE jobs SET status='sent', expires=?", old.UnixMilli())
	if sent, err := st2.IsSent(jobKey); err != nil || !sent {
		t.Fatalf("expected IsSent=true, got %v err=%v", sent, err)
	}
	if _, err := st2.CleanupHistory(30, time.Now()); err != nil {
		t.Fatalf("CleanupHistory failed: %v", err)
	}
	if _, err := st2.Counts(); err != nil {
		t.Fatalf("Counts failed: %v", err)
	}
	if _, err := st2.NextWake(); err != nil {
		t.Fatalf("NextWake failed: %v", err)
	}
	if _, err := st2.Retry(time.Now()); err != nil {
		t.Fatalf("Retry failed: %v", err)
	}
}
