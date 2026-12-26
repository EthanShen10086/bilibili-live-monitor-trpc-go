package monitor

import "time"

// CrossWindowTailCap bounds how long a live session may keep being polled after
// the monitoring window closes. A room stuck "live" upstream cannot poll forever.
const CrossWindowTailCap = 18 * time.Hour

// staleOfflineGap is the largest gap between the last confirmed-live observation
// and an offline detection that still yields a trustworthy duration:
// max(30m, 3 * notified_live_interval).
func staleOfflineGap(c Config) time.Duration {
	gap := 3 * time.Duration(c.NotifiedLiveSeconds()) * time.Second
	return max(30*time.Minute, gap)
}

// sessionAnchor returns the start of a tracked session, falling back to its last
// confirmed-live time when the upstream start time is unknown.
func sessionAnchor(ls LiveSession) time.Time {
	if ls.Start != "" {
		if t, err := time.Parse(time.RFC3339, ls.Start); err == nil {
			return t
		}
	}
	if ls.LastLiveAt > 0 {
		return time.UnixMilli(ls.LastLiveAt)
	}
	return time.Time{}
}

// crossWindowTail reports whether a room tracked as live should keep being
// polled outside the monitoring window until it is observed offline.
func crossWindowTail(db Repository, now time.Time) (bool, LiveSession, error) {
	reader, ok := db.(interface {
		ActiveLiveSession() (LiveSession, error)
	})
	if !ok {
		return false, LiveSession{}, nil
	}
	ls, err := reader.ActiveLiveSession()
	if err != nil || !ls.Live {
		return false, ls, err
	}
	anchor := sessionAnchor(ls)
	if anchor.IsZero() || now.Sub(anchor) > CrossWindowTailCap {
		return false, ls, nil
	}
	return true, ls, nil
}

// sameTrackedSession reports whether a live observation belongs to the tracked session.
func sameTrackedSession(o Observation, ls LiveSession) bool {
	if !ls.Live {
		return false
	}
	if o.RoomID != ls.RoomID {
		return false
	}
	return o.Start == "" || ls.Start == "" || o.Start == ls.Start
}

// tailObservation keeps cross-window tail polling from starting a new session
// outside the schedule. If the tracked session ended and the room is already
// live again with a different start, the observation is recorded as offline so
// the tracked session gets its end notice; the new session is only picked up
// when the next window opens.
func tailObservation(db Repository, o Observation) (Observation, bool, error) {
	if !o.Live {
		return o, true, nil
	}
	reader, ok := db.(interface {
		ActiveLiveSession() (LiveSession, error)
	})
	if !ok {
		return o, true, nil
	}
	ls, err := reader.ActiveLiveSession()
	if err != nil {
		return o, false, err
	}
	if sameTrackedSession(o, ls) {
		return o, true, nil
	}
	if !ls.Live {
		// The tracked session already ended; never open a new one outside the window.
		return o, false, nil
	}
	o.Live = false
	o.Start = ""
	return o, true, nil
}
