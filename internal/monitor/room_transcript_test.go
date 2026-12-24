package monitor

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func boolPtr(v bool) *bool { return &v }

func loadRoomConfig(t *testing.T, body string) Config {
	t.Helper()
	root := t.TempDir()
	// Start from the repository config so unrelated required sections stay valid.
	base, err := os.ReadFile("../../config.yaml")
	if err != nil {
		t.Fatal(err)
	}
	lines := []string{}
	skip := false
	for _, line := range strings.Split(string(base), "\n") {
		if len(line) > 0 && line[0] != ' ' && line[0] != '#' {
			skip = strings.HasPrefix(line, "subscription:") || strings.HasPrefix(line, "transcript:")
		}
		if !skip {
			lines = append(lines, line)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "config.yaml"), []byte(strings.Join(lines, "\n")+"\n"+body), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(root)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestRoomTranscriptEnabledResolution(t *testing.T) {
	c := loadRoomConfig(t, `
subscription:
  room_id: 1616
  rooms:
    - room_id: 1616
      alias: zettaranc
      transcript_enabled: false
    - room_id: 23564349
      alias: 呆咪(史诗级韭菜)
      transcript_enabled: true
    - room_id: 7734200
      alias: inherit
    - 5050
transcript:
  enabled: true
`)
	rooms, err := c.roomTargets()
	if err != nil {
		t.Fatal(err)
	}
	if len(rooms) != 4 {
		t.Fatalf("rooms=%+v", rooms)
	}
	want := map[int64]*bool{1616: boolPtr(false), 23564349: boolPtr(true), 7734200: nil, 5050: nil}
	wantEff := map[int64]bool{1616: false, 23564349: true, 7734200: true, 5050: true}
	for _, r := range rooms {
		w := want[r.RoomID]
		if (w == nil) != (r.TranscriptEnabled == nil) || (w != nil && *w != *r.TranscriptEnabled) {
			t.Fatalf("room %d transcript_enabled=%v want %v", r.RoomID, r.TranscriptEnabled, w)
		}
		if got := c.roomTranscriptEnabled(r); got != wantEff[r.RoomID] {
			t.Fatalf("room %d effective=%v want %v", r.RoomID, got, wantEff[r.RoomID])
		}
		rc := c.roomConfig(r)
		if rc.Transcript.Enabled != wantEff[r.RoomID] {
			t.Fatalf("room %d derived enabled=%v", r.RoomID, rc.Transcript.Enabled)
		}
		if rc.roomTranscriptOff != (r.RoomID == 1616) {
			t.Fatalf("room %d off=%v", r.RoomID, rc.roomTranscriptOff)
		}
		if rc.Subscription.RoomID != r.RoomID {
			t.Fatalf("derived room mismatch")
		}
	}
	summary := c.StartupSummary()
	list := summary["rooms"].([]map[string]any)
	for _, item := range list {
		if item["transcript_enabled"] != wantEff[item["room_id"].(int64)] {
			t.Fatalf("summary %v", item)
		}
	}

	// Global disabled: omitted inherits false, explicit true opts in.
	c.Transcript.Enabled = false
	for _, r := range rooms {
		exp := r.RoomID == 23564349
		if c.roomConfig(r).Transcript.Enabled != exp {
			t.Fatalf("global off: room %d derived enabled=%v", r.RoomID, c.roomConfig(r).Transcript.Enabled)
		}
	}
}

type perRoomTranscriptRecorder struct {
	mu     sync.Mutex
	starts map[int64]int
	stops  map[int64]int
}

func (r *perRoomTranscriptRecorder) StartLiveJob(_ context.Context, o Observation) error {
	r.mu.Lock()
	r.starts[o.RoomID]++
	r.mu.Unlock()
	return nil
}

func (r *perRoomTranscriptRecorder) StopLiveJob(_ context.Context, room int64) error {
	r.mu.Lock()
	r.stops[room]++
	r.mu.Unlock()
	return nil
}

func TestSupervisedRoomsHonorPerRoomTranscriptSwitch(t *testing.T) {
	c := activeConfig(t)
	one := 1
	c.Detector.Polling.IntervalMinutes = nil
	c.Detector.Polling.Interval = &one
	c.Transcript = TranscriptConfig{Enabled: true, Target: defaultTranscriptTarget, TimeoutSeconds: 2}
	c.Subscription.RoomID = 1616
	c.Subscription.Rooms = []RoomSpec{
		{RoomID: 1616, Alias: "zettaranc", TranscriptEnabled: boolPtr(false)},
		{RoomID: 23564349, Alias: "呆咪", TranscriptEnabled: boolPtr(true)},
		{RoomID: 7734200, Alias: "inherit"},
	}
	rec := &perRoomTranscriptRecorder{starts: map[int64]int{}, stops: map[int64]int{}}
	var sends atomic.Int32
	deps := Dependencies{
		Detector: testDetector(func(_ context.Context, rc Config) (Observation, error) {
			return Observation{RoomID: rc.Subscription.RoomID, Live: true, Title: "t", Start: "2026-12-27T12:00:00.000Z", At: time.Now().UnixMilli()}, nil
		}),
		Notifier:   testNotifier(func(context.Context, string, string) error { sends.Add(1); return nil }),
		Transcript: rec,
	}
	root := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- RunSupervised(ctx, root, c, NewHTTP(), deps) }()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		rec.mu.Lock()
		ok := rec.starts[23564349] > 0 && rec.starts[7734200] > 0
		rec.mu.Unlock()
		if ok && sends.Load() >= 3 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.starts[1616] != 0 || rec.stops[1616] != 0 {
		t.Fatalf("room 1616 opted out but transcript was called: %v %v", rec.starts, rec.stops)
	}
	if rec.starts[23564349] == 0 || rec.starts[7734200] == 0 {
		t.Fatalf("enabled rooms did not start transcription: %v", rec.starts)
	}
	if sends.Load() < 3 {
		t.Fatalf("live-start notifications missing: %d", sends.Load())
	}
}
