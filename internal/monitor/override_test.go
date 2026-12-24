package monitor

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func overrideTestConfig() Config {
	var c Config
	c.Schedule.Timezone = "Asia/Shanghai"
	c.Schedule.Weekdays = []int{3, 5, 6, 7}
	c.Schedule.Start = "18:00"
	c.Schedule.End = "24:00"
	return c
}

func TestTemporaryScheduleOverride(t *testing.T) {
	c := overrideTestConfig()
	// Thursday 2026-12-24 21:45 +08:00 is outside weekdays [3,5,6,7].
	thursday := time.Date(2026, 12, 24, 21, 45, 0, 0, time.FixedZone("CST", 8*3600))
	friday := time.Date(2026, 12, 25, 21, 45, 0, 0, time.FixedZone("CST", 8*3600))
	if c.InWindow(thursday) || !c.InWindow(friday) {
		t.Fatal("test schedule precondition failed")
	}
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "var"), 0o700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(root, TemporaryOverrideFile)

	// Missing file -> normal schedule.
	if c.InWindowWithOverride(root, thursday) {
		t.Fatal("missing override must fall back to normal schedule")
	}

	until := time.Date(2026, 12, 24, 23, 59, 59, 0, time.FixedZone("CST", 8*3600))
	if _, err := SetTemporaryOverride(root, until, "周四临时加播验收", thursday); err != nil {
		t.Fatal(err)
	}
	if !c.InWindowWithOverride(root, thursday) {
		t.Fatal("active override outside weekdays must open the window")
	}
	st := temporaryOverrideState(root, thursday)
	if !st.Active || st.Until != "2026-12-24T23:59:59+08:00" || st.Reason != "周四临时加播验收" {
		t.Fatalf("unexpected state %+v", st)
	}
	// Normal schedule unaffected when inside it.
	if !c.InWindowWithOverride(root, friday) {
		t.Fatal("normal window must stay open")
	}

	// Expired override -> normal schedule.
	after := until.Add(time.Second)
	if c.InWindowWithOverride(root, after) {
		t.Fatal("expired override must not open the window")
	}
	if st := temporaryOverrideState(root, after); st.Active || !st.Expired {
		t.Fatalf("expected expired state, got %+v", st)
	}
	if c.InWindowWithOverride(root, until) {
		t.Fatal("override must expire exactly at until")
	}

	// Cleared override -> normal schedule.
	if err := ClearTemporaryOverride(root); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Fatal("override file still present after clear")
	}
	if err := ClearTemporaryOverride(root); err != nil {
		t.Fatal("clearing a missing override must succeed")
	}
	if c.InWindowWithOverride(root, thursday) {
		t.Fatal("cleared override must fall back to normal schedule")
	}

	// Invalid files -> graceful fallback.
	for _, bad := range []string{"{not json", `{"until":"tomorrow"}`, `{}`} {
		if err := os.WriteFile(file, []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		if c.InWindowWithOverride(root, thursday) {
			t.Fatalf("invalid override %q must fall back to normal schedule", bad)
		}
		if temporaryOverrideState(root, thursday).Present {
			t.Fatalf("invalid override %q must not be reported", bad)
		}
	}

	// Past until is rejected.
	if _, err := SetTemporaryOverride(root, thursday.Add(-time.Minute), "", thursday); err == nil {
		t.Fatal("past until must be rejected")
	}
}

func TestOverrideCLI(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "config.yaml"), []byte("subscription:\n  room_id: 1616\ndetector:\n  mode: polling\n  polling:\n    interval_minutes: 1\n    timeout_seconds: 5\nschedule:\n  timezone: Asia/Shanghai\n  weekdays: [3, 5, 6, 7]\n  start: '18:00'\n  end: '24:00'\nnotification:\n  mode: feishu_group\n  pending_ttl_minutes: 30\n  group:\n    webhook_env: FEISHU_WEBHOOK\n    secret_env: FEISHU_WEBHOOK_SECRET\ndeployment:\n  active: local\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(root); err != nil {
		t.Skipf("test config rejected by Load: %v", err)
	}
	if err := overrideCLI(root, []string{"override", "set", "--duration", "2h", "--reason", "cli"}); err != nil {
		t.Fatal(err)
	}
	st := temporaryOverrideState(root, time.Now())
	if !st.Active || st.Reason != "cli" {
		t.Fatalf("set --duration failed: %+v", st)
	}
	future := time.Now().Add(3 * time.Hour).Format(time.RFC3339)
	if err := overrideCLI(root, []string{"override", "set", "--until=" + future}); err != nil {
		t.Fatal(err)
	}
	if err := overrideCLI(root, []string{"override", "status"}); err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]string{
		{"override", "set"},
		{"override", "set", "--duration", "2h", "--until", future},
		{"override", "set", "--duration", "-1h"},
		{"override", "set", "--until", "nope"},
		{"override", "bogus"},
	} {
		if err := overrideCLI(root, bad); err == nil {
			t.Fatalf("expected error for %v", bad)
		}
	}
	if err := overrideCLI(root, []string{"override", "clear"}); err != nil {
		t.Fatal(err)
	}
	if temporaryOverrideState(root, time.Now()).Present {
		t.Fatal("clear did not remove override")
	}
}

func TestSecondaryRoomSharesTemporaryOverride(t *testing.T) {
	c := overrideTestConfig()
	thursday := time.Date(2026, 12, 24, 21, 45, 0, 0, time.FixedZone("CST", 8*3600))
	root := t.TempDir()
	secondary := secondaryRoot(root, 23564349)
	if err := os.MkdirAll(filepath.Join(secondary, "var"), 0o700); err != nil {
		t.Fatal(err)
	}
	if c.InWindowWithOverride(secondary, thursday) {
		t.Fatal("no override anywhere must keep secondary room outside window")
	}
	until := time.Date(2026, 12, 24, 23, 59, 59, 0, time.FixedZone("CST", 8*3600))
	if _, err := SetTemporaryOverride(root, until, "周四临时加播", thursday); err != nil {
		t.Fatal(err)
	}
	if !c.InWindowWithOverride(root, thursday) || !c.InWindowWithOverride(secondary, thursday) {
		t.Fatal("deployment override must apply to primary and secondary rooms")
	}
	if c.InWindowWithOverride(secondary, until) {
		t.Fatal("expired override must not apply to secondary room")
	}
	if parent, ok := secondaryParentRoot(root); ok {
		t.Fatalf("deployment root must not be treated as secondary: %s", parent)
	}
}
