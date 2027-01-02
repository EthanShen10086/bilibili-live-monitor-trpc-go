package monitor

import (
	"encoding/base64"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestClosedStoreErrorBranches exercises SQLite error returns after the
// underlying database handle has been closed.
func TestClosedStoreErrorBranches(t *testing.T) {
	st, err := OpenStore(filepath.Join(t.TempDir(), "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	checks := map[string]error{}
	_, checks["Observe"] = st.Observe(Observation{RoomID: 1616, Live: true, At: now.UnixMilli()}, false, 60)
	_, checks["Due"] = st.Due(now)
	checks["Sent"] = st.Sent("k")
	_, checks["IsSent"] = st.IsSent("k")
	checks["Failed"] = st.Failed(&Job{Key: "k"}, errors.New("x"), now)
	_, checks["Retry"] = st.Retry(now)
	_, checks["ListFailedJobs"] = st.ListFailedJobs(10)
	_, checks["ReplayFailedJobs"] = st.ReplayFailedJobs("", now, 0)
	_, checks["Counts"] = st.Counts()
	_, checks["DataVersion"] = st.DataVersion()
	_, checks["NextWake"] = st.NextWake()
	_, checks["PollingPhase"] = st.PollingPhase(1616)
	_, checks["NextCleanupAt"] = st.NextCleanupAt(30, now)
	_, checks["CleanupHistory"] = st.CleanupHistory(30, now)
	_, checks["OldestPending"] = st.OldestPending()
	_, checks["ActiveLiveSession"] = st.ActiveLiveSession()
	failed := 0
	for name, e := range checks {
		if e == nil {
			t.Errorf("%s on closed DB returned nil error", name)
			continue
		}
		failed++
	}
	if failed < 10 {
		t.Fatalf("expected most closed-DB calls to fail, got %d", failed)
	}
}

func TestOpenStoreRejectsNonDatabaseFile(t *testing.T) {
	dir := t.TempDir()
	blocker := filepath.Join(dir, "blocker")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStore(filepath.Join(blocker, "state.sqlite")); err == nil {
		t.Fatal("expected OpenStore error when parent is a file")
	}
	bad := filepath.Join(dir, "bad.sqlite")
	if err := os.WriteFile(bad, []byte("this is definitely not a sqlite database file........"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStore(bad); err == nil {
		t.Fatal("expected OpenStore error for non-sqlite file")
	}
}

func TestExportImportRoundTripAndErrors(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "var"), 0o700); err != nil {
		t.Fatal(err)
	}
	st, err := OpenStore(filepath.Join(root, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Observe(Observation{RoomID: 1616, Live: true, Start: "2027-01-01T10:00:00Z", At: time.Now().UnixMilli()}, true, 60); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()
	snap, err := Export(root)
	if err != nil || snap == "" {
		t.Fatalf("Export failed: %v", err)
	}
	if _, err := base64.StdEncoding.DecodeString(snap); err != nil {
		t.Fatalf("Export returned non-base64: %v", err)
	}
	if err := Import(root, snap); err != nil {
		t.Fatalf("Import failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "var/state.sqlite.previous")); err != nil {
		t.Fatalf("expected .previous snapshot: %v", err)
	}
	fresh := t.TempDir()
	if err := os.MkdirAll(filepath.Join(fresh, "var"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := Import(fresh, snap); err != nil {
		t.Fatalf("Import into fresh root failed: %v", err)
	}
	if err := Import(fresh, "!!!not base64!!!"); err == nil {
		t.Fatal("expected invalid base64 error")
	}
}

func TestBoundedLogRotationAndPrune(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "logs", "app.log")
	base := time.Now()
	r := LogRotator{MaxSize: 64, MaxBackups: 2, MaxAge: time.Hour, Now: func() time.Time { return base }}
	for i := 0; i < 8; i++ {
		if err := r.Append(file, []byte("0123456789abcdef0123456789\n")); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	if _, err := os.Stat(file + ".1"); err != nil {
		t.Fatalf("expected rotated backup: %v", err)
	}
	if _, err := os.Stat(file + ".3"); !os.IsNotExist(err) {
		t.Fatalf("backup beyond MaxBackups should not exist: %v", err)
	}
	if err := r.Append(file, make([]byte, 200)); err != nil {
		t.Fatal(err)
	}
	old := base.Add(-48 * time.Hour)
	for _, b := range []string{file + ".1", file + ".2"} {
		_ = os.Chtimes(b, old, old)
	}
	if err := r.Append(file, []byte("after prune\n")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(file + ".2"); !os.IsNotExist(err) {
		t.Fatalf("expected expired backup pruned, got %v", err)
	}
	big := filepath.Join(dir, "big.log")
	if err := os.WriteFile(big, make([]byte, 500), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := r.Append(big, []byte("x")); err != nil {
		t.Fatal(err)
	}
	if st, err := os.Stat(big); err != nil || st.Size() > 65 {
		t.Fatalf("expected trimmed log, err=%v", err)
	}
	var zero LogRotator
	if zero.maxSize() != LogLimit || zero.maxBackups() != LogMaxBackups || zero.maxAge() != LogMaxAge || zero.now().IsZero() {
		t.Fatal("zero LogRotator defaults wrong")
	}
	if err := AppendBoundedLog(filepath.Join(dir, "default.log"), []byte("d\n")); err != nil {
		t.Fatal(err)
	}
	blocker := filepath.Join(dir, "file")
	_ = os.WriteFile(blocker, []byte("x"), 0o600)
	if err := r.Append(filepath.Join(blocker, "sub", "a.log"), []byte("x")); err == nil {
		t.Fatal("expected mkdir error")
	}
}
