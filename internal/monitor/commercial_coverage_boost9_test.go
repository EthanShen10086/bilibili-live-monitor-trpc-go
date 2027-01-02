package monitor

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRuntimeLockEventAndAtomicEdges(t *testing.T) {
	root := t.TempDir()
	release, err := Lock(root, "instance")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Lock(root, "instance"); err == nil {
		t.Fatal("expected ELOCKED while held")
	}
	release()

	// Stale lock directory older than 15s is reclaimed.
	stale := filepath.Join(root, "var", "stale.guard.lock")
	if err := os.MkdirAll(stale, 0o700); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-time.Minute)
	if err := os.Chtimes(stale, old, old); err != nil {
		t.Fatal(err)
	}
	rel2, err := Lock(root, "stale")
	if err != nil {
		t.Fatalf("expected stale lock reclaim, got %v", err)
	}
	rel2()

	// Lock fails when var is a regular file.
	badRoot := t.TempDir()
	if err := os.WriteFile(filepath.Join(badRoot, "var"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Lock(badRoot, "instance"); err == nil {
		t.Fatal("expected Lock error when var is a file")
	}

	// Event with an unencodable value takes the encode-error branch.
	Event(root, "unencodable", make(chan int))
	Event(root, "normal", map[string]any{"k": "v"})
	// Event log write failure: var/events.log is a directory.
	evRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(evRoot, "var", "events.log"), 0o700); err != nil {
		t.Fatal(err)
	}
	Event(evRoot, "write_fails", nil)

	// Atomic: rename fails when destination is a non-empty directory.
	dest := filepath.Join(t.TempDir(), "target")
	if err := os.MkdirAll(filepath.Join(dest, "child"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := Atomic(dest, []byte("x")); err == nil {
		t.Fatal("expected Atomic rename error onto directory")
	}
	blocker := filepath.Join(t.TempDir(), "file")
	_ = os.WriteFile(blocker, []byte("x"), 0o600)
	if err := Atomic(filepath.Join(blocker, "sub", "f"), []byte("x")); err == nil {
		t.Fatal("expected Atomic mkdir error")
	}
	if err := AtomicJSON(filepath.Join(t.TempDir(), "bad.json"), make(chan int)); err == nil {
		t.Fatal("expected AtomicJSON marshal error")
	}
}

func TestDLQPathsSecondaryRoomsAndErrors(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "var"), 0o700); err != nil {
		t.Fatal(err)
	}
	st, err := OpenStore(filepath.Join(root, "var/state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if _, err := st.Observe(Observation{RoomID: 1616, Live: true, Start: "s1", At: now.UnixMilli()}, true, 1); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	// Secondary room databases.
	for _, name := range []string{secondaryPrefix + "23564349", "not-secondary"} {
		dir := filepath.Join(root, "var", "rooms", name, "var")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if name == "not-secondary" {
			continue
		}
		s2, err := OpenStore(filepath.Join(dir, "state.sqlite"))
		if err != nil {
			t.Fatal(err)
		}
		_ = s2.Close()
	}
	paths, err := dlqDBPaths(root)
	if err != nil || len(paths) != 2 {
		t.Fatalf("expected primary + secondary paths, got %v err=%v", paths, err)
	}
	c := testConfig(t)
	c.MQ.Enabled = false
	res, err := ListDLQ(ctx, root, c, 0)
	if err != nil {
		t.Fatalf("ListDLQ failed: %v", err)
	}
	_ = res
	if _, err := ReplayDLQ(ctx, root, c, " ", 0); err != nil {
		t.Fatalf("ReplayDLQ failed: %v", err)
	}
	if h, r, err := reconcileLocalDLQ(paths, "", now, time.Minute); h || r || err != nil {
		t.Fatalf("empty key reconcile: %v %v %v", h, r, err)
	}
	if h, r, err := reconcileLocalDLQ(paths, "missing-key", now, time.Minute); h || r || err != nil {
		t.Fatalf("missing key reconcile: %v %v %v", h, r, err)
	}

	// Corrupt secondary database surfaces an error from list/replay.
	bad := filepath.Join(root, "var", "rooms", secondaryPrefix+"1", "var", "state.sqlite")
	if err := os.MkdirAll(filepath.Dir(bad), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bad, []byte("not sqlite but long enough to be a file header........"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ListDLQ(ctx, root, c, 50); err == nil {
		t.Fatal("expected ListDLQ error for corrupt secondary db")
	}
	if _, err := ReplayDLQ(ctx, root, c, "", 50); err == nil {
		t.Fatal("expected ReplayDLQ error for corrupt secondary db")
	}

	// var/rooms is a file -> ReadDir error.
	badRoot := t.TempDir()
	_ = os.MkdirAll(filepath.Join(badRoot, "var"), 0o700)
	_ = os.WriteFile(filepath.Join(badRoot, "var", "rooms"), []byte("x"), 0o600)
	if _, err := dlqDBPaths(badRoot); err == nil {
		t.Fatal("expected dlqDBPaths error when rooms is a file")
	}
}
