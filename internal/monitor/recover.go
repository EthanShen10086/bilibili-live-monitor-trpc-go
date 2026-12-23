package monitor

import (
	"log/slog"
	"runtime/debug"
)

// recoverAndLog swallows a panic in a background goroutine and records it with
// its stack, so an isolated failure (for example in optional transcription
// dispatch or status heartbeat reporting) cannot silently kill that loop or
// take down the whole monitor process. The supervisor (launchd KeepAlive or
// systemd Restart) still restarts the process if the main worker exits.
func recoverAndLog(component string) {
	if p := recover(); p != nil {
		slog.Error("goroutine_panicked", "component", component, "panic", RedactSecrets(toString(p)), "stack", string(debug.Stack()))
	}
}

func toString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case error:
		return t.Error()
	}
	return "non-string panic value"
}
