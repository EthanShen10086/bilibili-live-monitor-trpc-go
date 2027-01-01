package monitor

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/resource"
)

const (
	defaultDLQLimit       = 50
	maxDLQLimit           = 500
	defaultDLQReplayTTL   = 30 * time.Minute
	defaultDLQInspectWait = 200 * time.Millisecond
)

// DLQEntry represents a failed notification in SQLite or NATS JetStream DLQ.
type DLQEntry struct {
	Source    string    `json:"source"`
	Key       string    `json:"key"`
	EventKey  string    `json:"event_key,omitempty"`
	JobKey    string    `json:"job_key,omitempty"`
	StreamSeq uint64    `json:"stream_seq,omitempty"`
	RoomID    int64     `json:"room_id,omitempty"`
	Attempts  int       `json:"attempts"`
	Expires   int64     `json:"expires,omitempty"`
	LastError string    `json:"last_error,omitempty"`
	FailedAt  time.Time `json:"failed_at,omitempty"`
	Payload   string    `json:"payload,omitempty"`
}

// DLQListResult aggregates SQLite failed jobs and NATS JetStream DLQ messages.
type DLQListResult struct {
	SQLite    []DLQEntry `json:"sqlite"`
	NATS      []DLQEntry `json:"nats"`
	Total     int        `json:"total"`
	NATSError string     `json:"nats_error,omitempty"`
}

// DLQReplayResult summarizes replayed SQLite and NATS JetStream DLQ items.
type DLQReplayResult struct {
	SQLiteReplayed int64  `json:"sqlite_replayed"`
	NATSReplayed   int    `json:"nats_replayed"`
	TotalReplayed  int64  `json:"total_replayed"`
	NATSError      string `json:"nats_error,omitempty"`
}

func normalizeDLQLimit(limit int) int {
	if limit <= 0 {
		return defaultDLQLimit
	}
	if limit > maxDLQLimit {
		return maxDLQLimit
	}
	return limit
}

var dlqReplayMu sync.Mutex

// dlqDBPaths includes the primary room and every secondary room's isolated database.
func dlqDBPaths(root string) ([]string, error) {
	var paths []string
	add := func(path string) error {
		if _, err := os.Stat(path); err == nil {
			paths = append(paths, path)
		} else if !os.IsNotExist(err) {
			return err
		}
		return nil
	}
	if err := add(filepath.Join(root, "var/state.sqlite")); err != nil {
		return nil, err
	}
	dir := filepath.Join(root, "var", "rooms")
	entries, err := os.ReadDir(dir)
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	for _, entry := range entries {
		if entry.IsDir() && strings.HasPrefix(entry.Name(), secondaryPrefix) {
			if err := add(filepath.Join(dir, entry.Name(), "var/state.sqlite")); err != nil {
				return nil, err
			}
		}
	}
	return paths, nil
}

// ListDLQ inspects failed jobs in all room databases and (when MQ is enabled) NATS JetStream DLQ.
func ListDLQ(ctx context.Context, root string, c Config, limit int) (DLQListResult, error) {
	limit = normalizeDLQLimit(limit)
	out := DLQListResult{SQLite: []DLQEntry{}, NATS: []DLQEntry{}}
	paths, err := dlqDBPaths(root)
	if err != nil {
		return out, err
	}
	for _, path := range paths {
		if len(out.SQLite) >= limit {
			break
		}
		items, err := listDLQDatabase(path, limit-len(out.SQLite))
		if err != nil {
			return out, err
		}
		out.SQLite = append(out.SQLite, items...)
	}
	if c.MQ.Enabled {
		items, err := ListNATSDLQ(ctx, c.MQ, limit)
		if err != nil {
			out.NATSError = safeLogReason(err)
		} else {
			out.NATS = items
		}
	}
	out.Total = len(out.SQLite) + len(out.NATS)
	return out, nil
}

func listDLQDatabase(path string, limit int) ([]DLQEntry, error) {
	s, err := OpenStore(path)
	if err != nil {
		return nil, err
	}
	defer resource.Close(s)
	return s.ListFailedJobs(limit)
}

// ReplayDLQ re-enqueues failed notifications once, even when both SQLite and NATS retained the failure.
func ReplayDLQ(ctx context.Context, root string, c Config, key string, limit int) (DLQReplayResult, error) {
	dlqReplayMu.Lock()
	defer dlqReplayMu.Unlock()
	limit = normalizeDLQLimit(limit)
	key = strings.TrimSpace(key)
	var out DLQReplayResult
	ttl := time.Duration(c.Notification.TTL) * time.Minute
	if ttl <= 0 {
		ttl = defaultDLQReplayTTL
	}
	paths, err := dlqDBPaths(root)
	if err != nil {
		return out, err
	}
	now := time.Now()
	if c.MQ.Enabled {
		local := func(env mqLiveDLQEnvelope) (bool, error) {
			handled, replayed, err := reconcileLocalDLQ(paths, env.JobKey, now, ttl)
			if replayed {
				out.SQLiteReplayed++
			}
			return handled, err
		}
		n, err := replayNATSDLQ(ctx, c.MQ, key, limit, local)
		out.NATSReplayed = n
		if err != nil {
			out.NATSError = safeLogReason(err)
		}
	}
	for _, path := range paths {
		remaining := limit - int(out.SQLiteReplayed) - out.NATSReplayed
		if remaining <= 0 {
			break
		}
		n, err := replayDLQDatabase(path, key, now, ttl, remaining)
		out.SQLiteReplayed += n
		if err != nil {
			out.TotalReplayed = out.SQLiteReplayed + int64(out.NATSReplayed)
			return out, err
		}
	}
	out.TotalReplayed = out.SQLiteReplayed + int64(out.NATSReplayed)
	return out, nil
}

func replayDLQDatabase(path, key string, now time.Time, ttl time.Duration, limit int) (int64, error) {
	s, err := OpenStore(path)
	if err != nil {
		return 0, err
	}
	defer resource.Close(s)
	return s.replayFailedJobs(key, now, ttl, limit)
}

// reconcileLocalDLQ prefers the durable local job. Already sent or pending jobs are not sent again.
func reconcileLocalDLQ(paths []string, key string, now time.Time, ttl time.Duration) (bool, bool, error) {
	if key == "" {
		return false, false, nil
	}
	for _, path := range paths {
		handled, replayed, err := reconcileLocalDLQDatabase(path, key, now, ttl)
		if handled || err != nil {
			return handled, replayed, err
		}
	}
	return false, false, nil
}

func reconcileLocalDLQDatabase(path, key string, now time.Time, ttl time.Duration) (bool, bool, error) {
	s, err := OpenStore(path)
	if err != nil {
		return false, false, err
	}
	defer resource.Close(s)
	var status string
	err = s.DB.QueryRow("SELECT status FROM jobs WHERE key=?", key).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	if status != "failed" {
		return true, false, nil
	}
	n, err := s.replayFailedJobs(key, now, ttl, 1)
	return true, n > 0, err
}

func connectNATSJetStream(cfg MQConfig) (*nats.Conn, nats.JetStreamContext, error) {
	cfg = cfg.normalized()
	if err := checkTestLiveNATSGuard(cfg.NatsURL); err != nil {
		return nil, nil, err
	}
	opts, err := cfg.dialOptions(
		nats.Name("bilibili-live-monitor-dlq"),
		nats.Timeout(defaultMQConnectTimeout),
	)
	if err != nil {
		return nil, nil, err
	}
	nc, err := nats.Connect(cfg.NatsURL, opts...)
	if err != nil {
		return nil, nil, err
	}
	js, err := nc.JetStream()
	if err != nil {
		nc.Close()
		return nil, nil, err
	}
	return nc, js, nil
}

func dlqEntryFromMsg(msg *nats.Msg) (DLQEntry, mqLiveDLQEnvelope, error) {
	var env mqLiveDLQEnvelope
	if err := json.Unmarshal(msg.Data, &env); err != nil {
		return DLQEntry{}, env, err
	}
	var seq uint64
	if md, err := msg.Metadata(); err == nil && md != nil {
		seq = md.Sequence.Stream
	}
	key := env.EventKey
	if key == "" {
		key = env.JobKey
	}
	if key == "" && seq > 0 {
		key = strconv.FormatUint(seq, 10)
	}
	return DLQEntry{
		Source:    "nats",
		Key:       key,
		EventKey:  env.EventKey,
		JobKey:    env.JobKey,
		StreamSeq: seq,
		RoomID:    env.RoomID,
		Attempts:  env.Attempts,
		LastError: RedactSecrets(env.Error),
		FailedAt:  env.FailedAt,
	}, env, nil
}

func matchesDLQKey(entry DLQEntry, key string) bool {
	if key == "" {
		return true
	}
	if entry.Key == key || entry.EventKey == key || entry.JobKey == key {
		return true
	}
	return entry.StreamSeq > 0 && strconv.FormatUint(entry.StreamSeq, 10) == key
}

// ListNATSDLQ reads up to limit messages from the configured JetStream DLQ subject without deleting them.
func ListNATSDLQ(ctx context.Context, cfg MQConfig, limit int) ([]DLQEntry, error) {
	cfg = cfg.normalized()
	limit = normalizeDLQLimit(limit)
	nc, js, err := connectNATSJetStream(cfg)
	if err != nil {
		return nil, err
	}
	defer nc.Close()
	if _, err := js.StreamInfo(cfg.Stream, nats.Context(ctx)); err != nil {
		return nil, err
	}
	sub, err := js.PullSubscribe(cfg.DLQSubject, "", nats.BindStream(cfg.Stream), nats.DeliverAll(), nats.AckNone())
	if err != nil {
		return nil, err
	}
	defer func() { _ = sub.Unsubscribe() }() //nolint:errcheck // best-effort ephemeral consumer cleanup
	entries := []DLQEntry{}
	for len(entries) < limit && ctx.Err() == nil {
		batch := limit - len(entries)
		if batch > 64 {
			batch = 64
		}
		msgs, err := sub.Fetch(batch, nats.MaxWait(defaultDLQInspectWait))
		if err != nil {
			if errors.Is(err, nats.ErrTimeout) {
				break
			}
			return entries, err
		}
		if len(msgs) == 0 {
			break
		}
		for _, msg := range msgs {
			entry, _, decErr := dlqEntryFromMsg(msg)
			if decErr != nil {
				var seq uint64
				if md, mErr := msg.Metadata(); mErr == nil && md != nil {
					seq = md.Sequence.Stream
				}
				entries = append(entries, DLQEntry{
					Source:    "nats",
					Key:       strconv.FormatUint(seq, 10),
					StreamSeq: seq,
					LastError: fmt.Sprintf("unreadable dlq payload: %v", decErr),
				})
				continue
			}
			entries = append(entries, entry)
		}
		if len(msgs) < batch {
			break
		}
	}
	return entries, nil
}

// ReplayNATSDLQ republishes matching DLQ messages back to the main JetStream subject and deletes the DLQ copies.
func ReplayNATSDLQ(ctx context.Context, cfg MQConfig, key string, limit int) (int, error) {
	return replayNATSDLQ(ctx, cfg, key, limit, nil)
}

func replayNATSDLQ(ctx context.Context, cfg MQConfig, key string, limit int, local func(mqLiveDLQEnvelope) (bool, error)) (int, error) {
	cfg = cfg.normalized()
	limit = normalizeDLQLimit(limit)
	key = strings.TrimSpace(key)
	nc, js, err := connectNATSJetStream(cfg)
	if err != nil {
		return 0, err
	}
	defer nc.Close()
	if _, err := js.StreamInfo(cfg.Stream, nats.Context(ctx)); err != nil {
		return 0, err
	}
	sub, err := js.PullSubscribe(cfg.DLQSubject, "", nats.BindStream(cfg.Stream), nats.DeliverAll(), nats.AckNone())
	if err != nil {
		return 0, err
	}
	defer func() { _ = sub.Unsubscribe() }() //nolint:errcheck // best-effort ephemeral consumer cleanup
	replayed := 0
	processed := 0
	for processed < limit && ctx.Err() == nil {
		msgs, err := sub.Fetch(64, nats.MaxWait(defaultDLQInspectWait))
		if err != nil {
			if errors.Is(err, nats.ErrTimeout) {
				break
			}
			return replayed, err
		}
		if len(msgs) == 0 {
			break
		}
		for _, msg := range msgs {
			if processed >= limit {
				break
			}
			entry, dlqEnv, decErr := dlqEntryFromMsg(msg)
			if decErr != nil || !matchesDLQKey(entry, key) {
				continue
			}
			if local != nil {
				handled, localErr := local(dlqEnv)
				if localErr != nil {
					return replayed, localErr
				}
				if handled {
					processed++
					if entry.StreamSeq > 0 {
						if delErr := js.DeleteMsg(cfg.Stream, entry.StreamSeq); delErr != nil && !errors.Is(delErr, nats.ErrMsgNotFound) {
							return replayed, delErr
						}
					}
					continue
				}
			}
			payload, err := json.Marshal(dlqEnv.mqLiveEnvelope)
			if err != nil {
				return replayed, err
			}
			pubCtx, cancel := context.WithTimeout(ctx, defaultMQPublishTimeout)
			replayID := fmt.Sprintf("%s:replay:%s", entry.Key, ID())
			_, pubErr := js.Publish(cfg.Subject, payload, nats.Context(pubCtx), nats.MsgId(replayID))
			cancel()
			if pubErr != nil {
				return replayed, pubErr
			}
			if entry.StreamSeq > 0 {
				if delErr := js.DeleteMsg(cfg.Stream, entry.StreamSeq); delErr != nil && !errors.Is(delErr, nats.ErrMsgNotFound) {
					return replayed, delErr
				}
			}
			replayed++
			processed++
		}
		if len(msgs) < 64 {
			break
		}
	}
	return replayed, nil
}
