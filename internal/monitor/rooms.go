package monitor

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"
)

// RoomSpec is one monitored live room. YAML accepts a bare room number or a
// mapping with room_id and an optional alias (or label) shown in notifications.
type RoomSpec struct {
	RoomID int64  `yaml:"room_id"`
	Alias  string `yaml:"alias,omitempty"`
	Label  string `yaml:"label,omitempty"`
	// TranscriptEnabled optionally overrides the global transcript.enabled for
	// this room only. nil inherits the global setting. Feishu live-start and
	// live-end notifications are unaffected.
	TranscriptEnabled *bool `yaml:"transcript_enabled,omitempty"`
}

func (r *RoomSpec) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode {
		id, err := strconv.ParseInt(strings.TrimSpace(node.Value), 10, 64)
		if err != nil {
			return fmt.Errorf("room entry must be a room number or a mapping")
		}
		r.RoomID = id
		return nil
	}
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("room entry must be a room number or a mapping")
	}
	type plain RoomSpec
	var p plain
	if err := node.Decode(&p); err != nil {
		return fmt.Errorf("invalid room entry")
	}
	*r = RoomSpec(p)
	return nil
}

// Name returns the configured alias or label, trimmed.
func (r RoomSpec) Name() string {
	if v := strings.TrimSpace(r.Alias); v != "" {
		return v
	}
	return strings.TrimSpace(r.Label)
}

const (
	maxRooms        = 50
	maxAliasLength  = 64
	roomIDsEnvName  = "BILIBILI_ROOM_IDS"
	secondaryPrefix = "room-"
)

// roomTargets resolves the monitored rooms. The legacy subscription.room_id is
// always first (primary) when set, followed by subscription.rooms,
// subscription.room_ids and the optional BILIBILI_ROOM_IDS environment list.
// Duplicates keep the first occurrence and adopt a later alias if missing.
func (c Config) roomTargets() ([]RoomSpec, error) {
	var list []RoomSpec
	if c.Subscription.RoomID != 0 {
		list = append(list, RoomSpec{RoomID: c.Subscription.RoomID})
	}
	list = append(list, c.Subscription.Rooms...)
	for _, id := range c.Subscription.RoomIDs {
		list = append(list, RoomSpec{RoomID: id})
	}
	if !c.isolated {
		if v := strings.TrimSpace(os.Getenv(roomIDsEnvName)); v != "" {
			for _, part := range strings.Split(v, ",") {
				part = strings.TrimSpace(part)
				if part == "" {
					continue
				}
				id, err := strconv.ParseInt(part, 10, 64)
				if err != nil {
					return nil, fmt.Errorf("%s must be a comma-separated list of room numbers", roomIDsEnvName)
				}
				list = append(list, RoomSpec{RoomID: id})
			}
		}
	}
	index := map[int64]int{}
	var rooms []RoomSpec
	for _, r := range list {
		if r.RoomID <= 0 {
			return nil, fmt.Errorf("invalid room_id %d in rooms/room_ids", r.RoomID)
		}
		if len([]rune(r.Name())) > maxAliasLength {
			return nil, fmt.Errorf("room %d alias must be at most %d characters", r.RoomID, maxAliasLength)
		}
		if i, ok := index[r.RoomID]; ok {
			if rooms[i].Name() == "" && r.Name() != "" {
				rooms[i].Alias, rooms[i].Label = r.Name(), ""
			}
			// The legacy subscription.room_id entry carries no per-room flags, so a
			// later duplicate listing of the same room may supply transcript_enabled.
			if rooms[i].TranscriptEnabled == nil && r.TranscriptEnabled != nil {
				rooms[i].TranscriptEnabled = r.TranscriptEnabled
			}
			continue
		}
		index[r.RoomID] = len(rooms)
		r = RoomSpec{RoomID: r.RoomID, Alias: r.Name(), TranscriptEnabled: r.TranscriptEnabled}
		rooms = append(rooms, r)
	}
	if len(rooms) == 0 {
		return nil, fmt.Errorf("invalid room_id")
	}
	if len(rooms) > maxRooms {
		return nil, fmt.Errorf("at most %d rooms can be monitored", maxRooms)
	}
	return rooms, nil
}

// Rooms returns the monitored rooms in priority order; the first is primary.
func (c Config) Rooms() []RoomSpec {
	rooms, err := c.roomTargets()
	if err != nil {
		return nil
	}
	return rooms
}

// roomConfig derives the single-room configuration for one target.
func (c Config) roomConfig(r RoomSpec) Config {
	rc := c
	rc.Subscription.RoomID = r.RoomID
	rc.Subscription.Rooms = nil
	rc.Subscription.RoomIDs = nil
	rc.isolated = true
	rc.roomAlias = r.Name()
	if r.TranscriptEnabled != nil {
		rc.Transcript.Enabled = *r.TranscriptEnabled
		rc.roomTranscriptOff = !*r.TranscriptEnabled
	}
	return rc
}

// roomTranscriptEnabled reports the effective transcription switch of a room.
func (c Config) roomTranscriptEnabled(r RoomSpec) bool {
	if r.TranscriptEnabled != nil {
		return *r.TranscriptEnabled
	}
	return c.Transcript.Enabled
}

// secondaryRoot is the isolated state directory of a non-primary room.
func secondaryRoot(root string, room int64) string {
	return filepath.Join(root, "var", "rooms", secondaryPrefix+fmtRoom(room))
}

func secondarySubscriptionID(base string, room int64) string {
	suffix := "-r" + fmtRoom(room)
	if base == "" {
		base = "default"
	}
	if len(base)+len(suffix) > 64 {
		base = base[:64-len(suffix)]
	}
	return base + suffix
}

// roomAliases shares configured labels and area names between room workers and
// the notifiers that deliver their jobs.
type roomAliases struct {
	mu sync.RWMutex
	m  map[int64]string
}

func newRoomAliases(rooms []RoomSpec) *roomAliases {
	a := &roomAliases{m: map[int64]string{}}
	for _, r := range rooms {
		if r.Name() != "" {
			a.m[r.RoomID] = r.Name()
		}
	}
	return a
}

func (a *roomAliases) set(room int64, name string) {
	if a == nil || room <= 0 || name == "" {
		return
	}
	a.mu.Lock()
	a.m[room] = name
	a.mu.Unlock()
}

func (a *roomAliases) get(room int64) string {
	if a == nil {
		return ""
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.m[room]
}

// aliasDetector records the real room id mapping for a configured short id.
type aliasDetector struct {
	Detector
	aliases *roomAliases
	alias   string
}

func (d aliasDetector) Probe(ctx context.Context, c Config) (Observation, error) {
	o, err := d.Detector.Probe(ctx, c)
	if err == nil && d.alias != "" {
		d.aliases.set(c.Subscription.RoomID, d.alias)
		d.aliases.set(o.RoomID, d.alias)
	}
	return o, err
}

// RunSupervised runs one worker per configured room. With a single room it is
// exactly RunWithDependencies on the original root, preserving legacy state.
// Additional rooms run in var/rooms/room-<id> with independent SQLite state,
// locks, status and logs; a failing secondary room is restarted with backoff
// and never stops the primary room or other rooms.
func RunSupervised(ctx context.Context, root string, c Config, h *HTTP, deps Dependencies) error {
	rooms, err := c.roomTargets()
	if err != nil {
		return err
	}
	slog.Info("monitor_config_summary", "summary", c.StartupSummary())
	if len(rooms) <= 1 {
		if len(rooms) == 1 {
			c = c.roomConfig(rooms[0])
			if rooms[0].Name() != "" {
				c.isolated = true
			}
		}
		return RunWithDependencies(ctx, root, c, h, deps)
	}
	aliases := newRoomAliases(rooms)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if c.MQ.Enabled && deps.mq == nil {
		bridge := newNATSLiveBridge(c.MQ, deps.Observer)
		bridge.Start(runCtx)
		defer bridge.Close()
		deps.mq = bridge
	}
	var wg sync.WaitGroup
	primaryDone := make(chan error, 1)
	for i, r := range rooms {
		rc := c.roomConfig(r)
		rd := deps
		if r.Name() != "" {
			if rd.Detector == nil {
				rd.Detector = h
			}
			rd.Detector = aliasDetector{Detector: rd.Detector, aliases: aliases, alias: r.Name()}
		}
		rd.roomAliases = aliases
		if i == 0 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				primaryDone <- RunWithDependencies(runCtx, root, rc, h, rd)
			}()
			continue
		}
		if rc.Platform.StorageMode() == "postgres" {
			rc.Platform.SubscriptionID = secondarySubscriptionID(c.Platform.SubscriptionID, r.RoomID)
		}
		roomRoot := secondaryRoot(root, r.RoomID)
		wg.Add(1)
		go func(room int64) {
			defer wg.Done()
			superviseRoom(runCtx, root, roomRoot, room, rc, h, rd)
		}(r.RoomID)
	}
	var primaryErr error
	select {
	case primaryErr = <-primaryDone:
		cancel()
	case <-runCtx.Done():
	}
	wg.Wait()
	if primaryErr == nil {
		select {
		case primaryErr = <-primaryDone:
		default:
		}
	}
	return primaryErr
}

func superviseRoom(ctx context.Context, root, roomRoot string, room int64, c Config, h *HTTP, deps Dependencies) {
	failures := 0
	for ctx.Err() == nil {
		if err := os.MkdirAll(roomRoot, 0o700); err != nil {
			Event(root, "room_worker_error", map[string]any{"room_id": room, "error": err.Error()})
		} else {
			started := time.Now()
			err := runRoomSafely(ctx, roomRoot, c, h, deps)
			if ctx.Err() != nil {
				return
			}
			if time.Since(started) > 10*time.Minute {
				failures = 0
			}
			failures++
			reason := "stopped"
			if err != nil {
				reason = err.Error()
			}
			Event(root, "room_worker_restarting", map[string]any{"room_id": room, "error": reason, "failures": failures})
		}
		if failures == 0 {
			failures = 1
		}
		if Pause(ctx, Backoff(failures, 5)) != nil {
			return
		}
	}
}

func runRoomSafely(ctx context.Context, roomRoot string, c Config, h *HTTP, deps Dependencies) (err error) {
	defer func() {
		if recover() != nil {
			err = fmt.Errorf("room worker panicked")
		}
	}()
	return RunWithDependencies(ctx, roomRoot, c, h, deps)
}
