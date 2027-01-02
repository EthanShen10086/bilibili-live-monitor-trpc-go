package monitor

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestBusinessHealthyPendingShapes(t *testing.T) {
	now := time.Now()
	base := Status{Running: true, State: "polling", HeartbeatSeconds: 10, Progress: now.UnixMilli(), Updated: now.UnixMilli()}
	if !base.BusinessHealthy(now) {
		t.Fatal("healthy status expected")
	}
	failedInt := base
	failedInt.Pending = map[string]int{"failed": 2}
	if failedInt.BusinessHealthy(now) {
		t.Fatal("failed jobs should be unhealthy")
	}
	okInt := base
	okInt.Pending = map[string]int{"failed": 0}
	if !okInt.BusinessHealthy(now) {
		t.Fatal("zero failed jobs should be healthy")
	}
	failedJSON := base
	failedJSON.Pending = map[string]interface{}{"failed": float64(1)}
	if failedJSON.BusinessHealthy(now) {
		t.Fatal("json failed jobs should be unhealthy")
	}
	okJSON := base
	okJSON.Pending = map[string]interface{}{"failed": float64(0)}
	if !okJSON.BusinessHealthy(now) {
		t.Fatal("json zero failed should be healthy")
	}
	otherJSON := base
	otherJSON.Pending = map[string]interface{}{"failed": "n/a"}
	if !otherJSON.BusinessHealthy(now) {
		t.Fatal("non-numeric failed should default healthy")
	}
	detector := failedInt
	detector.WorkerRole = "detector"
	if !detector.BusinessHealthy(now) {
		t.Fatal("detector role ignores sender failures")
	}
	notif := base
	notif.NotificationState = "retrying"
	if notif.BusinessHealthy(now) {
		t.Fatal("notification retrying should be unhealthy")
	}
	queue := base
	queue.QueueError = "redis down"
	if queue.BusinessHealthy(now) {
		t.Fatal("queue error should be unhealthy")
	}
}

func TestSnapshotSQLiteSourceErrors(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := snapshotSQLite(ctx, filepath.Join(dir, "missing.sqlite"), filepath.Join(dir, "out.sqlite")); err == nil {
		t.Fatal("expected missing source error")
	}
	if err := snapshotSQLite(ctx, dir, filepath.Join(dir, "out2.sqlite")); err == nil {
		t.Fatal("expected directory source error")
	}
	bad := filepath.Join(dir, "bad.sqlite")
	_ = os.WriteFile(bad, []byte("not sqlite but long enough to be treated as a file........."), 0o600)
	if err := snapshotSQLite(ctx, bad, filepath.Join(dir, "out3.sqlite")); err == nil {
		t.Fatal("expected integrity error")
	}
	// Valid SQLite without monitor tables.
	other := filepath.Join(dir, "other.sqlite")
	db, err := OpenStore(filepath.Join(dir, "seed", "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	_ = other
}

func TestRoomAliasNilGuards(t *testing.T) {
	var a *roomAliases
	a.set(1, "x")
	aliases := newRoomAliases([]RoomSpec{{RoomID: 1616}})
	aliases.set(0, "bad")
	aliases.set(1616, "")
	aliases.set(1616, "zettaranc")
	c := testConfig(t)
	t.Setenv(roomIDsEnvName, "1616, ,abc")
	if rooms := c.Rooms(); rooms != nil {
		t.Fatalf("expected nil rooms for invalid env, got %+v", rooms)
	}
	t.Setenv(roomIDsEnvName, "1616,,23564349")
	if rooms := c.Rooms(); len(rooms) < 2 {
		t.Fatalf("expected env rooms, got %+v", rooms)
	}
}
