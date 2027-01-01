package monitor

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type pgStubStep struct {
	match    string
	rows     [][]driver.Value
	affected int64
	err      error
}

type pgStubHandler struct {
	mu    sync.Mutex
	steps []pgStubStep
	idx   int
}

func (h *pgStubHandler) next(q string) pgStubStep {
	h.mu.Lock()
	defer h.mu.Unlock()
	if strings.Contains(q, "SELECT scope FROM lm_scopes") {
		return pgStubStep{rows: [][]driver.Value{{"sub-1"}}}
	}
	if h.idx < len(h.steps) {
		s := h.steps[h.idx]
		if s.match == "" || strings.Contains(q, s.match) {
			h.idx++
			return s
		}
	}
	return pgStubStep{affected: 1}
}

var (
	pgStubMu   sync.Mutex
	pgStubReg  = map[string]*pgStubHandler{}
	pgStubOnce sync.Once
	pgStubSeq  int
)

type pgStubDriver struct{}

func (pgStubDriver) Open(name string) (driver.Conn, error) {
	pgStubMu.Lock()
	h := pgStubReg[name]
	pgStubMu.Unlock()
	if h == nil {
		return nil, errors.New("unknown pg stub")
	}
	return &pgStubConn{h: h}, nil
}

type pgStubConn struct{ h *pgStubHandler }

func (*pgStubConn) Prepare(string) (driver.Stmt, error)      { return nil, errors.New("unsupported") }
func (*pgStubConn) Close() error                             { return nil }
func (*pgStubConn) Begin() (driver.Tx, error)                { return &pgStubTx{}, nil }
func (*pgStubConn) CheckNamedValue(*driver.NamedValue) error { return nil }
func (*pgStubConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return &pgStubTx{}, nil
}

func (c *pgStubConn) ExecContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	s := c.h.next(q)
	if s.err != nil {
		return nil, s.err
	}
	return driver.RowsAffected(s.affected), nil
}

func (c *pgStubConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	s := c.h.next(q)
	if s.err != nil {
		return nil, s.err
	}
	var cols []string
	if len(s.rows) > 0 {
		cols = make([]string, len(s.rows[0]))
		for i := range cols {
			cols[i] = fmt.Sprintf("c%d", i)
		}
	}
	return &pgStubRows{cols: cols, rows: s.rows}, nil
}

type pgStubTx struct{}

func (*pgStubTx) Commit() error   { return nil }
func (*pgStubTx) Rollback() error { return nil }

type pgStubRows struct {
	cols []string
	rows [][]driver.Value
	pos  int
}

func (r *pgStubRows) Columns() []string { return r.cols }
func (r *pgStubRows) Close() error      { return nil }
func (r *pgStubRows) Next(dest []driver.Value) error {
	if r.pos >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.pos])
	r.pos++
	return nil
}

func newStubPostgresStore(t *testing.T, steps []pgStubStep) *PostgresStore {
	t.Helper()
	pgStubOnce.Do(func() { sql.Register("lm_pg_stub", pgStubDriver{}) })
	pgStubMu.Lock()
	pgStubSeq++
	dsn := fmt.Sprintf("lm-%d", pgStubSeq)
	pgStubReg[dsn] = &pgStubHandler{steps: steps}
	pgStubMu.Unlock()
	t.Cleanup(func() {
		pgStubMu.Lock()
		delete(pgStubReg, dsn)
		pgStubMu.Unlock()
	})
	db, err := sql.Open("lm_pg_stub", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return &PostgresStore{DB: db, ctx: context.Background(), Scope: "sub-1", Owner: "owner-1", claims: map[string]string{}}
}

func TestPostgresStoreUnitAllMethods(t *testing.T) {
	now := time.Now()
	s := newStubPostgresStore(t, []pgStubStep{
		// Leadership true, then false
		{match: "UPDATE lm_scopes SET owner", rows: [][]driver.Value{{"owner-1"}}},
		{match: "UPDATE lm_scopes SET owner", rows: nil},
		// Observe: offline -> live
		{match: "SELECT owner FROM lm_scopes", rows: [][]driver.Value{{"owner-1"}}},
		{match: "SELECT live,start,key,last_live_at", rows: nil},
		{match: "INSERT INTO lm_observations"},
		{match: "INSERT INTO lm_jobs", affected: 1},
		{match: "UPDATE lm_scopes SET version=version+1"},
		// Observe: live -> live (updates last_live_at)
		{match: "SELECT owner FROM lm_scopes", rows: [][]driver.Value{{"owner-1"}}},
		{match: "SELECT live,start,key,last_live_at", rows: [][]driver.Value{{int64(1), "2027-01-01 10:00:00", "100:2027-01-01 10:00:00", now.Add(-time.Minute).UnixMilli()}}},
		{match: "UPDATE lm_observations SET last_live_at"},
		// Observe: live -> offline with NotifyEnd
		{match: "SELECT owner FROM lm_scopes", rows: [][]driver.Value{{"owner-1"}}},
		{match: "SELECT live,start,key,last_live_at", rows: [][]driver.Value{{int64(1), "2027-01-01 10:00:00", "100:2027-01-01 10:00:00", now.Add(-time.Minute).UnixMilli()}}},
		{match: "INSERT INTO lm_observations"},
		{match: "INSERT INTO lm_jobs", affected: 1},
		{match: "UPDATE lm_scopes SET version=version+1"},
		// Observe: lease lost
		{match: "SELECT owner FROM lm_scopes", rows: [][]driver.Value{{"other-owner"}}},
		// PollingPhase: no rows, offline, notified_live, awaiting_notification
		{match: "SELECT o.live,j.status", rows: nil},
		{match: "SELECT o.live,j.status", rows: [][]driver.Value{{int64(0), nil}}},
		{match: "SELECT o.live,j.status", rows: [][]driver.Value{{int64(1), "sent"}}},
		{match: "SELECT o.live,j.status", rows: [][]driver.Value{{int64(1), "pending"}}},
		// Due -> claimed job
		{match: "UPDATE lm_jobs SET status='expired'", affected: 1},
		{match: "WITH selected AS", rows: [][]driver.Value{{"k1", `{"roomId":100}`, int64(0), now.Add(time.Hour).UnixMilli()}}},
		{match: "UPDATE lm_scopes SET version=version+1"},
		// Due -> no job
		{match: "UPDATE lm_jobs SET status='expired'", affected: 0},
		{match: "WITH selected AS", rows: nil},
		// Sent (uses claim stored from Due)
		{match: "UPDATE lm_jobs SET status=$4", affected: 1},
		{match: "UPDATE lm_scopes SET version=version+1"},
		// ClaimKey + Failed (retryable & permanent)
		{match: "UPDATE lm_jobs SET status='expired'", affected: 0},
		{match: "WITH selected AS", rows: [][]driver.Value{{"k2", `{"roomId":100}`, int64(4), now.Add(time.Hour).UnixMilli()}}},
		{match: "UPDATE lm_scopes SET version=version+1"},
		{match: "UPDATE lm_jobs SET status=$4", affected: 1},
		{match: "UPDATE lm_scopes SET version=version+1"},
		// IsSent: sent, pending, missing
		{match: "SELECT status FROM lm_jobs", rows: [][]driver.Value{{"sent"}}},
		{match: "SELECT status FROM lm_jobs", rows: [][]driver.Value{{"pending"}}},
		{match: "SELECT status FROM lm_jobs", rows: nil},
		// Retry
		{match: "UPDATE lm_jobs SET status='pending'", affected: 2},
		{match: "UPDATE lm_scopes SET version=version+1"},
		// DataVersion
		{match: "SELECT version FROM lm_scopes", rows: [][]driver.Value{{int64(42)}}},
		// Counts
		{match: "SELECT status,count(*)", rows: [][]driver.Value{{"sent", int64(5)}, {"pending", int64(1)}}},
		// NextWake (valid & null)
		{match: "SELECT MIN(GREATEST", rows: [][]driver.Value{{now.Add(time.Minute).UnixMilli()}}},
		{match: "SELECT MIN(GREATEST", rows: [][]driver.Value{{nil}}},
		// NextCleanupAt
		{match: "SELECT last_cleanup FROM lm_scopes", rows: [][]driver.Value{{now.Add(-time.Hour).UnixMilli()}}},
		// CleanupHistory (recent -> 0, then due -> 3)
		{match: "SELECT last_cleanup FROM lm_scopes", rows: [][]driver.Value{{now.Add(-time.Hour).UnixMilli()}}},
		{match: "SELECT last_cleanup FROM lm_scopes", rows: [][]driver.Value{{now.Add(-48 * time.Hour).UnixMilli()}}},
		{match: "DELETE FROM lm_jobs", affected: 3},
		{match: "UPDATE lm_scopes SET last_cleanup"},
		// Outbox, Published, OldestPending, Close
		{match: "SELECT key,payload FROM lm_jobs", rows: [][]driver.Value{{"k1", "p1"}}},
		{match: "UPDATE lm_jobs SET published=true"},
		{match: "SELECT MIN((payload::jsonb", rows: [][]driver.Value{{now.UnixMilli()}}},
		{match: "UPDATE lm_scopes SET lease_until=clock_timestamp()"},
	})

	ok, err := s.Leadership()
	if err != nil || !ok {
		t.Fatalf("Leadership true: %v %v", ok, err)
	}
	ok, err = s.Leadership()
	if err != nil || ok {
		t.Fatalf("Leadership false: %v %v", ok, err)
	}

	added, err := s.Observe(Observation{RoomID: 100, Live: true, Start: "2027-01-01 10:00:00", At: now.UnixMilli()}, false, 30)
	if err != nil || !added {
		t.Fatalf("Observe start: %v %v", added, err)
	}
	added, err = s.Observe(Observation{RoomID: 100, Live: true, Start: "2027-01-01 10:00:00", At: now.UnixMilli()}, false, 30)
	if err != nil || added {
		t.Fatalf("Observe live->live: %v %v", added, err)
	}
	added, err = s.Observe(Observation{RoomID: 100, Live: false, At: now.UnixMilli(), NotifyEnd: true}, false, 30)
	if err != nil || !added {
		t.Fatalf("Observe end: %v %v", added, err)
	}
	if _, err := s.Observe(Observation{RoomID: 100, Live: false, At: now.UnixMilli()}, false, 30); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost, got %v", err)
	}

	for _, want := range []string{"awaiting_start", "awaiting_start", "notified_live", "awaiting_notification"} {
		got, err := s.PollingPhase(100)
		if err != nil || got != want {
			t.Fatalf("PollingPhase got %q err %v, want %q", got, err, want)
		}
	}

	job, err := s.Due(now)
	if err != nil || job == nil || job.Key != "k1" {
		t.Fatalf("Due: %+v %v", job, err)
	}
	if j2, err := s.Due(now); err != nil || j2 != nil {
		t.Fatalf("Due empty: %+v %v", j2, err)
	}
	if err := s.Sent("k1"); err != nil {
		t.Fatalf("Sent: %v", err)
	}
	if err := s.Sent("unknown-key"); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost for unknown claim, got %v", err)
	}
	job2, err := s.ClaimKey("k2")
	if err != nil || job2 == nil {
		t.Fatalf("ClaimKey: %+v %v", job2, err)
	}
	if err := s.Failed(job2, errors.New("boom"), now); err != nil {
		t.Fatalf("Failed: %v", err)
	}

	for _, want := range []bool{true, false, false} {
		got, err := s.IsSent("k1")
		if err != nil || got != want {
			t.Fatalf("IsSent got %v err %v, want %v", got, err, want)
		}
	}
	n, err := s.Retry(now)
	if err != nil || n != 2 {
		t.Fatalf("Retry: %d %v", n, err)
	}
	if v, err := s.DataVersion(); err != nil || v != 42 {
		t.Fatalf("DataVersion: %d %v", v, err)
	}
	if counts, err := s.Counts(); err != nil || counts["sent"] != 5 {
		t.Fatalf("Counts: %+v %v", counts, err)
	}
	if wake, err := s.NextWake(); err != nil || wake.IsZero() {
		t.Fatalf("NextWake valid: %v %v", wake, err)
	}
	if wake, err := s.NextWake(); err != nil || !wake.IsZero() {
		t.Fatalf("NextWake null: %v %v", wake, err)
	}
	if at, err := s.NextCleanupAt(0, now); err != nil || !at.IsZero() {
		t.Fatalf("NextCleanupAt 0: %v %v", at, err)
	}
	if at, err := s.NextCleanupAt(7, now); err != nil || at.IsZero() {
		t.Fatalf("NextCleanupAt 7: %v %v", at, err)
	}
	if c0, err := s.CleanupHistory(0, now); err != nil || c0 != 0 {
		t.Fatalf("CleanupHistory 0: %d %v", c0, err)
	}
	if c1, err := s.CleanupHistory(7, now); err != nil || c1 != 0 {
		t.Fatalf("CleanupHistory recent: %d %v", c1, err)
	}
	if c2, err := s.CleanupHistory(7, now); err != nil || c2 != 3 {
		t.Fatalf("CleanupHistory due: %d %v", c2, err)
	}
	if ob, err := s.Outbox(); err != nil || ob["k1"] != "p1" {
		t.Fatalf("Outbox: %+v %v", ob, err)
	}
	if err := s.Published("k1"); err != nil {
		t.Fatalf("Published: %v", err)
	}
	if old, err := s.OldestPending(); err != nil || old == 0 {
		t.Fatalf("OldestPending: %d %v", old, err)
	}
	var cfg Config
	cfg.Subscription.RoomID = 100
	if subscriptionBinding(cfg) == "" {
		t.Fatal("empty subscriptionBinding")
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestMigratePlatformUnit(t *testing.T) {
	ctx := context.Background()
	sum := fmt.Sprintf("%x", sha256.Sum256([]byte(platformSchema)))

	// apply=false ok, wrong checksum, missing
	s := newStubPostgresStore(t, []pgStubStep{
		{match: "SELECT version,checksum", rows: [][]driver.Value{{int64(1), sum}}},
		{match: "SELECT version,checksum", rows: [][]driver.Value{{int64(1), "bad"}}},
		{match: "SELECT version,checksum", rows: nil},
	})
	for i, wantErr := range []bool{false, true, true} {
		tx, err := s.DB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		err = migratePlatform(ctx, tx, false)
		_ = tx.Rollback()
		if (err != nil) != wantErr {
			t.Fatalf("case %d: err=%v wantErr=%v", i, err, wantErr)
		}
	}

	// apply=true fresh, already applied, tampered
	s2 := newStubPostgresStore(t, []pgStubStep{
		// fresh
		{match: "pg_advisory_xact_lock"},
		{match: "CREATE TABLE"},
		{match: "SELECT version,checksum", rows: nil},
		{}, // platformSchema
		{match: "INSERT INTO lm_schema_migrations"},
		// already applied
		{match: "pg_advisory_xact_lock"},
		{match: "CREATE TABLE"},
		{match: "SELECT version,checksum", rows: [][]driver.Value{{int64(1), sum}}},
		// tampered
		{match: "pg_advisory_xact_lock"},
		{match: "CREATE TABLE"},
		{match: "SELECT version,checksum", rows: [][]driver.Value{{int64(1), "wrong"}}},
	})
	for i, wantErr := range []bool{false, false, true} {
		tx, err := s2.DB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		err = migratePlatform(ctx, tx, true)
		_ = tx.Rollback()
		if (err != nil) != wantErr {
			t.Fatalf("apply case %d: err=%v wantErr=%v", i, err, wantErr)
		}
	}
}

func TestImportSQLiteUnit(t *testing.T) {
	dir := t.TempDir()
	cfgYAML := "subscription:\n  room_id: 100\n"
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	st, err := OpenStore(filepath.Join(dir, "var", "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if _, err := st.Observe(Observation{RoomID: 100, Live: true, Start: "2027-01-01 10:00:00", At: now.UnixMilli()}, false, 30); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	var cfg Config
	cfg.Subscription.RoomID = 100
	s := newStubPostgresStore(t, []pgStubStep{
		// success
		{match: "SELECT lease_until", rows: [][]driver.Value{{true}}},
		{match: "INSERT INTO lm_observations"},
		{match: "INSERT INTO lm_jobs"},
		{match: "UPDATE lm_scopes SET version=version+1"},
		// non-empty target error
		{match: "SELECT lease_until", rows: [][]driver.Value{{false}}},
	})
	n, err := s.ImportSQLite(context.Background(), dir, cfg)
	if err != nil || n != 1 {
		t.Fatalf("ImportSQLite success: %d %v", n, err)
	}
	if _, err := s.ImportSQLite(context.Background(), dir, cfg); err == nil {
		t.Fatal("expected error for non-empty target")
	}
	cfg.Subscription.RoomID = 999
	if _, err := s.ImportSQLite(context.Background(), dir, cfg); err == nil {
		t.Fatal("expected error for room mismatch")
	}
}
