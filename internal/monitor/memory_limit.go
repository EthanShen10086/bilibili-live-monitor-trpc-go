package monitor

import (
	"os"
	"runtime/debug"
)

// DefaultMemoryLimitBytes caps Go heap growth on local machines unless the
// operator explicitly configures GOMEMLIMIT in the environment.
const DefaultMemoryLimitBytes int64 = 512 << 20

// ConfigureMemoryLimit applies a safe soft memory limit when GOMEMLIMIT is unset.
// It returns the applied limit in bytes, or 0 when left to GOMEMLIMIT.
func ConfigureMemoryLimit() int64 {
	if os.Getenv("GOMEMLIMIT") != "" {
		return 0
	}
	debug.SetMemoryLimit(DefaultMemoryLimitBytes)
	return DefaultMemoryLimitBytes
}
