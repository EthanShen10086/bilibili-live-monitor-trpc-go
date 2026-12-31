package monitor

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/resource"
)

const (
	// LogLimit is the maximum size of each active or rotated log file (10 MB).
	LogLimit = 10 * 1024 * 1024
	// LogMaxBackups is the maximum number of rotated backup files retained (.1..5).
	LogMaxBackups = 5
	// LogMaxAge is the maximum age of rotated backup files before pruning (14 days).
	LogMaxAge     = 14 * 24 * time.Hour
	logChunkLimit = 64 * 1024
)

// LogRotator performs thread-safe size- and age-bounded log rotation.
type LogRotator struct {
	MaxSize    int64
	MaxBackups int
	MaxAge     time.Duration
	Now        func() time.Time
}

var (
	defaultLogRotator = LogRotator{
		MaxSize:    LogLimit,
		MaxBackups: LogMaxBackups,
		MaxAge:     LogMaxAge,
		Now:        time.Now,
	}
	logFileLocks sync.Map
)

func lockLogFile(file string) func() {
	clean := filepath.Clean(file)
	v, _ := logFileLocks.LoadOrStore(clean, &sync.Mutex{})
	mu, ok := v.(*sync.Mutex)
	if !ok {
		return func() {}
	}
	mu.Lock()
	return mu.Unlock
}

func (r LogRotator) maxSize() int64 {
	if r.MaxSize > 0 {
		return r.MaxSize
	}
	return LogLimit
}

func (r LogRotator) maxBackups() int {
	if r.MaxBackups > 0 {
		return r.MaxBackups
	}
	return LogMaxBackups
}

func (r LogRotator) maxAge() time.Duration {
	if r.MaxAge > 0 {
		return r.MaxAge
	}
	return LogMaxAge
}

func (r LogRotator) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func trimLogTo(file string, limit int64) error {
	stat, err := os.Stat(file)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if stat.Size() <= limit {
		return nil
	}
	f, err := os.Open(file)
	if err != nil {
		return err
	}
	tail := make([]byte, limit)
	_, err = f.ReadAt(tail, stat.Size()-limit)
	resource.Close(f)
	if err != nil {
		return err
	}
	return os.WriteFile(file, tail, 0o600)
}

func (r LogRotator) pruneExpired(file string) error {
	cutoff := r.now().Add(-r.maxAge())
	for i := 1; i <= r.maxBackups(); i++ {
		backup := fmt.Sprintf("%s.%d", file, i)
		stat, err := os.Stat(backup)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		if stat.ModTime().Before(cutoff) {
			if err := os.Remove(backup); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
	}
	return nil
}

func (r LogRotator) rotate(file string) error {
	backups := r.maxBackups()
	oldest := fmt.Sprintf("%s.%d", file, backups)
	if err := os.Remove(oldest); err != nil && !os.IsNotExist(err) {
		return err
	}
	for i := backups; i >= 2; i-- {
		src := fmt.Sprintf("%s.%d", file, i-1)
		dst := fmt.Sprintf("%s.%d", file, i)
		if err := os.Rename(src, dst); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	if err := os.Rename(file, file+".1"); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// Append writes p to file, rotating when size exceeds MaxSize and pruning backups
// older than MaxAge. Safe for concurrent calls across goroutines.
func (r LogRotator) Append(file string, p []byte) error {
	unlock := lockLogFile(file)
	defer unlock()

	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		return err
	}
	limit := r.maxSize()
	chunkLimit := min(int64(logChunkLimit), limit)
	if int64(len(p)) > chunkLimit {
		p = p[int64(len(p))-chunkLimit:]
	}
	if err := r.pruneExpired(file); err != nil {
		return err
	}
	if err := trimLogTo(file, limit); err != nil {
		return err
	}
	for i := 1; i <= r.maxBackups(); i++ {
		if err := trimLogTo(fmt.Sprintf("%s.%d", file, i), limit); err != nil {
			return err
		}
	}
	if stat, err := os.Stat(file); err == nil && stat.Size()+int64(len(p)) > limit {
		if err := r.rotate(file); err != nil {
			return err
		}
	}
	f, err := os.OpenFile(file, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(p)
	return errors.Join(err, f.Close())
}

// AppendBoundedLog appends p to file using the default 10 MB / 5 backups / 14 days policy.
func AppendBoundedLog(file string, p []byte) error {
	return defaultLogRotator.Append(file, p)
}

type logWriter struct {
	file string
	mu   sync.Mutex
}

func (w *logWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := AppendBoundedLog(w.file, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

func copyLogs(file string, r *os.File, done chan<- struct{}) {
	defer recoverAndLog("managed_log_copy")
	defer resource.Close(r)
	defer close(done)
	_, err := io.CopyBuffer(&logWriter{file: file}, r, make([]byte, 32*1024))
	resource.LogError("copy_logs", err)
}
