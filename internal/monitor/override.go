package monitor

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// TemporaryOverrideFile is the root-relative path of the auto-expiring schedule override.
const TemporaryOverrideFile = "var/temporary-override.json"

// TemporaryOverride lets an operator temporarily monitor outside schedule.weekdays / start..end
// without editing config.yaml. It expires automatically once now >= until.
type TemporaryOverride struct {
	Until     string `json:"until"`
	Reason    string `json:"reason,omitempty"`
	CreatedAt string `json:"created_at"`
}

// ReadTemporaryOverride returns the stored override. Missing or invalid files yield (nil, err)
// and callers must fall back to the normal schedule.
func ReadTemporaryOverride(root string) (*TemporaryOverride, error) {
	b, err := os.ReadFile(filepath.Join(root, TemporaryOverrideFile))
	if os.IsNotExist(err) {
		// Secondary rooms run in <root>/var/rooms/room-<id>; they share the
		// deployment-wide override stored in <root>/var/temporary-override.json.
		if parent, ok := secondaryParentRoot(root); ok {
			b, err = os.ReadFile(filepath.Join(parent, TemporaryOverrideFile))
		}
	}
	if err != nil {
		return nil, err
	}
	var o TemporaryOverride
	if err := json.Unmarshal(b, &o); err != nil {
		return nil, fmt.Errorf("invalid temporary override JSON")
	}
	if _, err := time.Parse(time.RFC3339, o.Until); err != nil {
		return nil, fmt.Errorf("invalid temporary override until")
	}
	return &o, nil
}

// secondaryParentRoot returns the deployment root when root is a secondary
// room state directory (<root>/var/rooms/room-<id>).
func secondaryParentRoot(root string) (string, bool) {
	clean := filepath.Clean(root)
	roomsDir := filepath.Dir(clean)
	varDir := filepath.Dir(roomsDir)
	if !strings.HasPrefix(filepath.Base(clean), secondaryPrefix) || filepath.Base(roomsDir) != "rooms" || filepath.Base(varDir) != "var" {
		return "", false
	}
	return filepath.Dir(varDir), true
}

// TemporaryOverrideState describes the override as seen at a given instant.
type TemporaryOverrideState struct {
	Present bool
	Active  bool
	Until   string
	Reason  string
	Expired bool
}

func temporaryOverrideState(root string, now time.Time) TemporaryOverrideState {
	o, err := ReadTemporaryOverride(root)
	if err != nil || o == nil {
		return TemporaryOverrideState{}
	}
	until, err := time.Parse(time.RFC3339, o.Until)
	if err != nil {
		return TemporaryOverrideState{}
	}
	return TemporaryOverrideState{Present: true, Active: now.Before(until), Until: until.Format(time.RFC3339), Reason: o.Reason, Expired: !now.Before(until)}
}

// InWindowWithOverride evaluates the normal schedule first and, when outside it, honors an
// active temporary override read fresh from disk on every call.
func (c Config) InWindowWithOverride(root string, now time.Time) bool {
	if c.InWindow(now) {
		return true
	}
	return temporaryOverrideState(root, now).Active
}

// SetTemporaryOverride writes the override atomically.
func SetTemporaryOverride(root string, until time.Time, reason string, now time.Time) (TemporaryOverride, error) {
	if !until.After(now) {
		return TemporaryOverride{}, fmt.Errorf("override until must be in the future")
	}
	o := TemporaryOverride{Until: until.Format(time.RFC3339), Reason: strings.TrimSpace(reason), CreatedAt: now.Format(time.RFC3339)}
	return o, AtomicJSON(filepath.Join(root, TemporaryOverrideFile), o)
}

// ClearTemporaryOverride removes the override file; a missing file is not an error.
func ClearTemporaryOverride(root string) error {
	err := os.Remove(filepath.Join(root, TemporaryOverrideFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func overrideCLI(root string, args []string) error {
	sub := "status"
	if len(args) > 1 {
		sub = args[1]
	}
	now := time.Now()
	switch sub {
	case "set":
		var duration, untilArg, reason string
		rest := args[2:]
		for i := 0; i < len(rest); i++ {
			k, v, inline := strings.Cut(rest[i], "=")
			if !inline {
				if i+1 >= len(rest) {
					return fmt.Errorf("missing value for %s", k)
				}
				v = rest[i+1]
				i++
			}
			switch k {
			case "--duration":
				duration = v
			case "--until":
				untilArg = v
			case "--reason":
				reason = v
			default:
				return fmt.Errorf("unknown override option %s", k)
			}
		}
		if (duration == "") == (untilArg == "") {
			return fmt.Errorf("override set requires exactly one of --duration or --until")
		}
		var until time.Time
		if duration != "" {
			d, err := time.ParseDuration(duration)
			if err != nil || d <= 0 {
				return fmt.Errorf("invalid --duration (use e.g. 90m or 4h)")
			}
			until = now.Add(d)
		} else {
			t, err := time.Parse(time.RFC3339, untilArg)
			if err != nil {
				return fmt.Errorf("invalid --until (use RFC3339, e.g. 2026-12-24T23:59:59+08:00)")
			}
			until = t
		}
		if _, err := SetTemporaryOverride(root, until, reason, now); err != nil {
			return err
		}
	case "clear":
		if err := ClearTemporaryOverride(root); err != nil {
			return err
		}
	case "status":
	default:
		return fmt.Errorf("usage: monitor override set (--duration 4h | --until RFC3339) [--reason TEXT] | override status | override clear")
	}
	st := temporaryOverrideState(root, now)
	return Print(map[string]any{
		"file":                         TemporaryOverrideFile,
		"temporary_override_present":   st.Present,
		"temporary_override_active":    st.Active,
		"temporary_override_expired":   st.Expired,
		"temporary_override_until":     st.Until,
		"temporary_override_reason":    st.Reason,
		"normal_schedule_in_window":    scheduleInWindowForCLI(root, now),
		"effective_in_window":          scheduleInWindowForCLI(root, now) || st.Active,
		"takes_effect_without_restart": true,
	})
}

func scheduleInWindowForCLI(root string, now time.Time) bool {
	c, err := Load(root)
	if err != nil {
		return false
	}
	return c.InWindow(now)
}
