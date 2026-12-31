package observability

import (
	"context"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

var processStartTime = time.Now()

type rssCache struct {
	mu      sync.Mutex
	value   float64
	updated time.Time
}

func (c *rssCache) read() float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.updated.IsZero() && time.Since(c.updated) < 5*time.Second && c.value > 0 {
		return c.value
	}
	v := sampleProcessRSSBytes()
	c.value = v
	c.updated = time.Now()
	return v
}

func sampleProcessRSSBytes() float64 {
	if runtime.GOOS == "linux" {
		if v, ok := readLinuxStatmRSS(); ok {
			return v
		}
	}
	if v, ok := readPSProcessRSS(); ok {
		return v
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return float64(ms.Sys)
}

func readLinuxStatmRSS() (float64, bool) {
	data, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0, false
	}
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0, false
	}
	pages, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil || pages <= 0 {
		return 0, false
	}
	return float64(pages) * float64(os.Getpagesize()), true
}

func readPSProcessRSS() (float64, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ps", "-o", "rss=", "-p", strconv.Itoa(os.Getpid())).Output()
	if err != nil {
		return 0, false
	}
	kib, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil || kib <= 0 {
		return 0, false
	}
	return float64(kib) * 1024, true
}
