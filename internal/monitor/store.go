package monitor

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/resource"

	_ "modernc.org/sqlite"
)

type (
	Store struct{ DB *sql.DB }
	Job   struct {
		Key, Payload string
		Attempts     int
		Expires      int64
	}
)

func ID() string {
	b := make([]byte, 16)
	if _, e := rand.Read(b); e != nil {
		panic(e)
	}
	return hex.EncodeToString(b)
}

func OpenStore(file string) (*Store, error) {
	if e := os.MkdirAll(filepath.Dir(file), 0o700); e != nil {
		return nil, e
	}
	db, e := sql.Open("sqlite", file)
	if e != nil {
		return nil, e
	}
	db.SetMaxOpenConns(1)
	_, e = db.Exec(`PRAGMA journal_mode=DELETE; PRAGMA busy_timeout=5000;
CREATE TABLE IF NOT EXISTS observations(room INTEGER PRIMARY KEY,live INTEGER NOT NULL,start TEXT,key TEXT);
CREATE TABLE IF NOT EXISTS maintenance(id INTEGER PRIMARY KEY,last_cleanup INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS jobs(key TEXT PRIMARY KEY,payload TEXT NOT NULL,status TEXT NOT NULL DEFAULT 'pending',attempts INTEGER NOT NULL DEFAULT 0,next INTEGER NOT NULL,expires INTEGER NOT NULL,last_error TEXT);
    CREATE INDEX IF NOT EXISTS jobs_pending_next ON jobs(next) WHERE status='pending';
    CREATE INDEX IF NOT EXISTS jobs_pending_expires ON jobs(expires) WHERE status='pending';`)
	if e != nil {
		resource.Close(db)
		return nil, e
	}
	if e = ensureSQLiteColumn(db, "observations", "last_live_at", "INTEGER"); e != nil {
		resource.Close(db)
		return nil, e
	}
	if e = os.Chmod(file, 0o600); e != nil {
		resource.Close(db)
		return nil, e
	}
	return &Store{db}, nil
}

type resolvedObservation struct {
	key          string
	actualStart  string
	liveInt      int
	sameSession  bool
	nextLastLive sql.NullInt64
}

func resolveObservationState(o Observation, live int, start, key sql.NullString, lastLive sql.NullInt64) resolvedObservation {
	k, actual := "", o.Start
	l := 0
	if o.Live {
		l = 1
		if o.Start != "" {
			k = fmtRoom(o.RoomID) + ":start:" + o.Start
		} else if live == 1 {
			k = key.String
		} else {
			k = fmtRoom(o.RoomID) + ":local:" + ID()
		}
		if live == 1 && key.Valid && (o.Start == "" || !start.Valid || start.String == o.Start) {
			k = key.String
		}
		if actual == "" && live == 1 {
			actual = start.String
		}
	} else {
		actual = ""
	}
	sameSession := o.Live && live == 1 && key.Valid && key.String == k
	nextLastLive := lastLive
	if o.Live && (!sameSession || !lastLive.Valid || o.At-lastLive.Int64 >= lastLivePersistStepMs) {
		nextLastLive = sql.NullInt64{Int64: o.At, Valid: o.At > 0}
	}
	return resolvedObservation{key: k, actualStart: actual, liveInt: l, sameSession: sameSession, nextLastLive: nextLastLive}
}

func insertJobAffected(res sql.Result, err error) (bool, error) {
	if err != nil {
		return false, err
	}
	count, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return count > 0, nil
}

func (s *Store) Observe(o Observation, catchup bool, ttl int) (bool, error) {
	tx, e := s.DB.Begin()
	if e != nil {
		return false, e
	}
	defer resource.Rollback(tx)
	var live int
	var start, key sql.NullString
	var lastLive sql.NullInt64
	e = tx.QueryRow("SELECT live,start,key,last_live_at FROM observations WHERE room=?", o.RoomID).Scan(&live, &start, &key, &lastLive)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return false, e
	}
	state := resolveObservationState(o, live, start, key, lastLive)
	if errors.Is(e, sql.ErrNoRows) || live != state.liveInt || start.String != state.actualStart || key.String != state.key {
		if _, e = tx.Exec("INSERT OR REPLACE INTO observations(room,live,start,key,last_live_at) VALUES(?,?,?,?,?)", o.RoomID, state.liveInt, nullable(state.actualStart), nullable(state.key), nullableInt(state.nextLastLive)); e != nil {
			return false, e
		}
	} else if o.Live && state.nextLastLive != lastLive {
		if _, e = tx.Exec("UPDATE observations SET last_live_at=? WHERE room=?", nullableInt(state.nextLastLive), o.RoomID); e != nil {
			return false, e
		}
	}
	if state.sameSession {
		return false, tx.Commit()
	}
	added := false
	if endKey, endPayload, ok := liveEndJob(o, live, key, start, lastLive, catchup); ok {
		r, err := tx.Exec("INSERT OR IGNORE INTO jobs(key,payload,next,expires) VALUES(?,?,?,?)", endKey, endPayload, o.At, o.At+int64(ttl)*60000)
		if added, err = insertJobAffected(r, err); err != nil {
			return false, err
		}
	}
	if state.key != "" {
		o.Start = state.actualStart
		b, err := json.Marshal(Notice{Observation: o, Key: state.key, Catchup: catchup})
		if err != nil {
			return false, err
		}
		r, err := tx.Exec("INSERT OR IGNORE INTO jobs(key,payload,next,expires) VALUES(?,?,?,?)", state.key, string(b), o.At, o.At+int64(ttl)*60000)
		if added, err = insertJobAffected(r, err); err != nil {
			return false, err
		}
	}
	return added, tx.Commit()
}

func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func (s *Store) Due(now time.Time) (*Job, error) {
	_, e := s.DB.Exec("UPDATE jobs SET status='expired' WHERE status='pending' AND expires<=?", now.UnixMilli())
	if e != nil {
		return nil, e
	}
	var j Job
	e = s.DB.QueryRow("SELECT key,payload,attempts,expires FROM jobs WHERE status='pending' AND next<=? ORDER BY next LIMIT 1", now.UnixMilli()).Scan(&j.Key, &j.Payload, &j.Attempts, &j.Expires)
	if errors.Is(e, sql.ErrNoRows) {
		return nil, nil
	}
	return &j, e
}

func (s *Store) Sent(k string) error {
	_, e := s.DB.Exec("UPDATE jobs SET status='sent',last_error=NULL WHERE key=?", k)
	return e
}

func (s *Store) IsSent(k string) (bool, error) {
	var status string
	err := s.DB.QueryRow("SELECT status FROM jobs WHERE key=?", k).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return status == "sent", nil
}

func (s *Store) Failed(j *Job, err error, now time.Time) error {
	state := "failed"
	if Retryable(err) {
		state = "pending"
	}
	_, e := s.DB.Exec("UPDATE jobs SET status=?,attempts=attempts+1,next=?,last_error=? WHERE key=?", state, now.Add(RetryDelay(err, j.Attempts+1, 5)).UnixMilli(), err.Error(), j.Key)
	return e
}

func (s *Store) Retry(now time.Time) (int64, error) {
	r, e := s.DB.Exec("UPDATE jobs SET status='pending',next=?,last_error=NULL WHERE status='failed' AND expires>?", now.UnixMilli(), now.UnixMilli())
	if e != nil {
		return 0, e
	}
	return r.RowsAffected()
}

// ListFailedJobs returns permanently failed notification jobs stored in SQLite.
func (s *Store) ListFailedJobs(limit int) ([]DLQEntry, error) {
	limit = normalizeDLQLimit(limit)
	rows, err := s.DB.Query("SELECT key,payload,attempts,expires,COALESCE(last_error,'') FROM jobs WHERE status='failed' ORDER BY next DESC LIMIT ?", limit)
	if err != nil {
		return nil, err
	}
	defer resource.Close(rows)
	entries := []DLQEntry{}
	for rows.Next() {
		var e DLQEntry
		var lastErr string
		if err := rows.Scan(&e.Key, &e.Payload, &e.Attempts, &e.Expires, &lastErr); err != nil {
			return nil, err
		}
		e.Source = "sqlite"
		e.JobKey = e.Key
		e.LastError = RedactSecrets(lastErr)
		var notice Notice
		if json.Unmarshal([]byte(e.Payload), &notice) == nil {
			e.RoomID = notice.RoomID
			e.EventKey = notice.Key
		}
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

// ReplayFailedJobs re-queues failed notification jobs back to pending and extends expiry if needed.
func (s *Store) ReplayFailedJobs(key string, now time.Time, extendTTL time.Duration) (int64, error) {
	return s.replayFailedJobs(key, now, extendTTL, -1)
}

func (s *Store) replayFailedJobs(key string, now time.Time, extendTTL time.Duration, limit int) (int64, error) {
	if extendTTL <= 0 {
		extendTTL = defaultDLQReplayTTL
	}
	nowMs := now.UnixMilli()
	minExpires := now.Add(extendTTL).UnixMilli()
	res, err := s.DB.Exec(
		"UPDATE jobs SET status='pending',next=?,expires=CASE WHEN expires<? THEN ? ELSE expires END,last_error=NULL WHERE status='failed' AND key IN (SELECT key FROM jobs WHERE status='failed' AND (?='' OR key=?) ORDER BY next DESC LIMIT ?)",
		nowMs, minExpires, minExpires, key, key, limit,
	)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *Store) Counts() (map[string]int, error) {
	rows, e := s.DB.Query("SELECT status,count(*) FROM jobs GROUP BY status")
	if e != nil {
		return nil, e
	}
	defer resource.Close(rows)
	m := map[string]int{}
	for rows.Next() {
		var k string
		var n int
		if e = rows.Scan(&k, &n); e != nil {
			return nil, e
		}
		m[k] = n
	}
	return m, rows.Err()
}

func (s *Store) DataVersion() (int64, error) {
	var v int64
	e := s.DB.QueryRow("PRAGMA data_version").Scan(&v)
	return v, e
}

func (s *Store) NextWake() (time.Time, error) {
	var next, expires sql.NullInt64
	if e := s.DB.QueryRow("SELECT MIN(next),MIN(expires) FROM jobs WHERE status='pending'").Scan(&next, &expires); e != nil {
		return time.Time{}, e
	}
	if !next.Valid {
		return time.Time{}, nil
	}
	return time.UnixMilli(min(next.Int64, expires.Int64)), nil
}

func (s *Store) PollingPhase(room int64) (string, error) {
	var live int
	var status sql.NullString
	e := s.DB.QueryRow("SELECT o.live,j.status FROM observations o LEFT JOIN jobs j ON o.key=j.key WHERE o.room=?", room).Scan(&live, &status)
	if errors.Is(e, sql.ErrNoRows) {
		return "awaiting_start", nil
	}
	if e != nil {
		return "", e
	}
	if live != 1 {
		return "awaiting_start", nil
	}
	if status.String == "sent" {
		return "notified_live", nil
	}
	return "awaiting_notification", nil
}

func (s *Store) NextCleanupAt(days int, now time.Time) (time.Time, error) {
	if days == 0 {
		return time.Time{}, nil
	}
	var last int64
	e := s.DB.QueryRow("SELECT last_cleanup FROM maintenance WHERE id=1").Scan(&last)
	if errors.Is(e, sql.ErrNoRows) {
		return now, nil
	}
	if e != nil {
		return time.Time{}, e
	}
	return Earliest(now.Add(24*time.Hour), time.UnixMilli(last).Add(24*time.Hour)), nil
}

func (s *Store) CleanupHistory(days int, now time.Time) (int64, error) {
	if days == 0 {
		return 0, nil
	}
	tx, e := s.DB.Begin()
	if e != nil {
		return 0, e
	}
	defer resource.Rollback(tx)
	var last int64
	e = tx.QueryRow("SELECT last_cleanup FROM maintenance WHERE id=1").Scan(&last)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return 0, e
	}
	if e == nil && now.UnixMilli() >= last && now.Sub(time.UnixMilli(last)) < 24*time.Hour {
		return 0, nil
	}
	r, e := tx.Exec(`DELETE FROM jobs WHERE key IN (SELECT key FROM jobs
 WHERE status IN ('sent','failed','expired') AND expires<?
 AND key NOT IN (SELECT key FROM observations WHERE key IS NOT NULL)
 ORDER BY expires,key LIMIT 200)`, now.Add(-time.Duration(days)*24*time.Hour).UnixMilli())
	if e != nil {
		return 0, e
	}
	n, e := r.RowsAffected()
	if e != nil {
		return 0, e
	}
	if _, e = tx.Exec("INSERT OR REPLACE INTO maintenance(id,last_cleanup) VALUES(1,?)", now.UnixMilli()); e != nil {
		return 0, e
	}
	return n, tx.Commit()
}

func (s *Store) Close() error { return s.DB.Close() }

func (s *Store) OldestPending() (int64, error) {
	var oldest sql.NullInt64
	err := s.DB.QueryRow("SELECT MIN(CAST(json_extract(payload,'$.detectedAt') AS INTEGER)) FROM jobs WHERE status='pending'").Scan(&oldest)
	return oldest.Int64, err
}

// liveEndJob builds the deduplicated live-end notice for a session that was
// previously observed live and is now offline.
func liveEndJob(o Observation, live int, key, start sql.NullString, lastLive sql.NullInt64, catchup bool) (string, string, bool) {
	if o.Live || !o.NotifyEnd || live != 1 || !key.Valid || key.String == "" {
		return "", "", false
	}
	end := o
	end.Start = start.String
	n := Notice{Observation: end, Key: key.String + ":end", Catchup: catchup, Kind: "end", EndedAt: o.At}
	if ref, delayed := delayedEndDetection(o, lastLive, start); delayed {
		n.EndDelayed, n.LastLiveAt = true, ref
	}
	b, err := json.Marshal(n)
	if err != nil {
		return "", "", false
	}
	return n.Key, string(b), true
}

// lastLivePersistStepMs throttles last_live_at writes so unchanged live
// observations keep avoiding writes; the stale-gap threshold is >= 30 minutes,
// so a <=30s lag in the persisted timestamp is irrelevant.
const lastLivePersistStepMs = 30 * 1000

func nullableInt(v sql.NullInt64) any {
	if !v.Valid {
		return nil
	}
	return v.Int64
}

// ensureSQLiteColumn adds a column to an existing table when it is missing
// (backwards-compatible, idempotent schema migration).
func ensureSQLiteColumn(db *sql.DB, table, column, decl string) error {
	rows, err := db.Query("SELECT name FROM pragma_table_info(?)", table)
	if err != nil {
		return err
	}
	found := false
	for rows.Next() {
		var name string
		if err = rows.Scan(&name); err != nil {
			resource.Close(rows)
			return err
		}
		if name == column {
			found = true
		}
	}
	err = rows.Err()
	resource.Close(rows)
	if err != nil || found {
		return err
	}
	_, err = db.Exec("ALTER TABLE " + table + " ADD COLUMN " + column + " " + decl)
	return err
}

// LiveSession is the persisted live-tracking state of one room.
type LiveSession struct {
	RoomID     int64
	Live       bool
	Start      string
	Key        string
	LastLiveAt int64 // Unix ms of the last observation that confirmed the room live; 0 if unknown.
}

// ActiveLiveSession returns the tracked session of this worker's room.
// Each room worker owns an isolated SQLite database with at most one tracked row.
func (s *Store) ActiveLiveSession() (LiveSession, error) {
	var ls LiveSession
	var live int
	var start, key sql.NullString
	var last sql.NullInt64
	err := s.DB.QueryRow("SELECT room,live,start,key,last_live_at FROM observations ORDER BY live DESC, room LIMIT 1").Scan(&ls.RoomID, &live, &start, &key, &last)
	if errors.Is(err, sql.ErrNoRows) {
		return LiveSession{}, nil
	}
	if err != nil {
		return LiveSession{}, err
	}
	ls.Live, ls.Start, ls.Key, ls.LastLiveAt = live == 1, start.String, key.String, last.Int64
	return ls, nil
}

// delayedEndDetection reports whether an offline detection at o.At is too far
// from the last confirmed-live time to trust EndedAt-Start as the duration.
// Legacy rows without last_live_at fall back to the session start.
func delayedEndDetection(o Observation, lastLive sql.NullInt64, start sql.NullString) (int64, bool) {
	if o.StaleAfterMs <= 0 {
		return 0, false
	}
	ref := int64(0)
	if lastLive.Valid && lastLive.Int64 > 0 {
		ref = lastLive.Int64
	} else if start.Valid && start.String != "" {
		if t, err := time.Parse(time.RFC3339, start.String); err == nil {
			ref = t.UnixMilli()
		}
	}
	if ref <= 0 {
		return 0, false
	}
	return ref, o.At-ref > o.StaleAfterMs
}
