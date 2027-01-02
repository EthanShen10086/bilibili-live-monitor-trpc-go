package observability

import (
	"sync"
	"time"

	"github.com/EthanShen10086/bilibili-common-go/procutil"
)

var processStartTime = procutil.ProcessStartTime()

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
	v := float64(procutil.ProcessRSSBytes())
	c.value = v
	c.updated = time.Now()
	return v
}
