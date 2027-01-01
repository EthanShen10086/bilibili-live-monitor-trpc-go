package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/domain"
	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/secrets"
	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/monitor"
)

// stubStep describes one expected SQL exec or query response.
type stubStep struct {
	match    string
	cols     []string
	rows     [][]driver.Value
	affected int64
	err      error
}

type stubHandler struct {
	mu    sync.Mutex
	steps []stubStep
	idx   int
	// fallback handles any query matching substring if steps exhausted or unmatched
	fallback func(query string, args []driver.NamedValue) (stubStep, bool)
}

func (h *stubHandler) next(query string, args []driver.NamedValue) stubStep {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.idx < len(h.steps) {
		s := h.steps[h.idx]
		if s.match == "" || strings.Contains(query, s.match) {
			h.idx++
			return s
		}
	}
	if h.fallback != nil {
		if s, ok := h.fallback(query, args); ok {
			return s
		}
	}
	return stubStep{affected: 1}
}

var (
	stubRegistryMu sync.Mutex
	stubRegistry   = map[string]*stubHandler{}
	stubOnce       sync.Once
	stubSeq        int
)

type stubDriver struct{}

func (stubDriver) Open(name string) (driver.Conn, error) {
	stubRegistryMu.Lock()
	h := stubRegistry[name]
	stubRegistryMu.Unlock()
	if h == nil {
		return nil, errors.New("unknown stub dsn")
	}
	return &stubConn{h: h}, nil
}

type stubConn struct{ h *stubHandler }

func (c *stubConn) Prepare(string) (driver.Stmt, error)      { return nil, errors.New("not implemented") }
func (c *stubConn) Close() error                             { return nil }
func (c *stubConn) CheckNamedValue(*driver.NamedValue) error { return nil }
func (c *stubConn) Begin() (driver.Tx, error)                { return &stubTx{}, nil }
func (c *stubConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return &stubTx{}, nil
}

func (c *stubConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	s := c.h.next(query, args)
	if s.err != nil {
		return nil, s.err
	}
	return driver.RowsAffected(s.affected), nil
}

func (c *stubConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	s := c.h.next(query, args)
	if s.err != nil {
		return nil, s.err
	}
	cols := s.cols
	if len(cols) == 0 && len(s.rows) > 0 {
		cols = make([]string, len(s.rows[0]))
		for i := range cols {
			cols[i] = fmt.Sprintf("c%d", i)
		}
	}
	return &stubRows{cols: cols, rows: s.rows}, nil
}

type stubTx struct{}

func (*stubTx) Commit() error   { return nil }
func (*stubTx) Rollback() error { return nil }

type stubRows struct {
	cols []string
	rows [][]driver.Value
	pos  int
}

func (r *stubRows) Columns() []string { return r.cols }
func (r *stubRows) Close() error      { return nil }
func (r *stubRows) Next(dest []driver.Value) error {
	if r.pos >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.pos])
	r.pos++
	return nil
}

func newStubVault(t *testing.T) *secrets.Vault {
	t.Helper()
	k1 := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	k2 := base64.StdEncoding.EncodeToString([]byte("fedcba9876543210fedcba9876543210"))
	v, err := secrets.New("k2", map[string]string{"k1": k1, "k2": k2})
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func openStubDB(t *testing.T, h *stubHandler) *DB {
	t.Helper()
	stubOnce.Do(func() { sql.Register("ep_stub", stubDriver{}) })
	stubRegistryMu.Lock()
	stubSeq++
	dsn := fmt.Sprintf("dsn-%d", stubSeq)
	stubRegistry[dsn] = h
	stubRegistryMu.Unlock()
	t.Cleanup(func() {
		stubRegistryMu.Lock()
		delete(stubRegistry, dsn)
		stubRegistryMu.Unlock()
	})
	raw, err := sql.Open("ep_stub", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	return &DB{SQL: raw, Vault: newStubVault(t)}
}

func TestDBMigratePaths(t *testing.T) {
	ctx := context.Background()
	// Fresh migrate applies all migrations
	db := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "pg_advisory_xact_lock"},
		{match: "CREATE TABLE"},
		{match: "COALESCE(max(version)", rows: [][]driver.Value{{int64(0)}}},
		{match: "SELECT checksum", rows: nil}, // v1 not applied
		{},                                    // exec schema v1
		{match: "INSERT INTO ep_migrations"},
		{match: "SELECT checksum", rows: nil}, // v2 not applied
		{},                                    // exec schema v2
		{match: "INSERT INTO ep_migrations"},
	}})
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("fresh migrate failed: %v", err)
	}

	// Unsupported future version
	db2 := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "pg_advisory_xact_lock"},
		{match: "CREATE TABLE"},
		{match: "COALESCE(max(version)", rows: [][]driver.Value{{int64(99)}}},
	}})
	if err := db2.Migrate(ctx); err == nil {
		t.Fatal("expected unsupported version error")
	}

	// Already applied with matching checksum, then tampered checksum
	sum1 := fmt.Sprintf("%x", sha256.Sum256([]byte(migrations[0])))
	db3 := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "pg_advisory_xact_lock"},
		{match: "CREATE TABLE"},
		{match: "COALESCE(max(version)", rows: [][]driver.Value{{int64(2)}}},
		{match: "SELECT checksum", rows: [][]driver.Value{{sum1}}},
		{match: "SELECT checksum", rows: [][]driver.Value{{"tampered"}}},
	}})
	if err := db3.Migrate(ctx); err == nil {
		t.Fatal("expected tampered checksum error")
	}
}

func TestControlCRUDAndAuth(t *testing.T) {
	ctx := context.Background()
	admin := domain.Principal{Subject: "admin", PlatformAdmin: true}
	user := domain.Principal{Subject: "u1"}

	// Tenants
	db := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "FROM ep_tenants", rows: [][]driver.Value{{"t1", "Team 1", int64(10), int64(20)}}},
	}})
	c := Control{DB: db}
	tenants, err := c.Tenants(ctx, admin)
	if err != nil || len(tenants) != 1 || tenants[0].Name != "Team 1" {
		t.Fatalf("Tenants failed: %+v %v", tenants, err)
	}

	// CreateTenant forbidden / invalid / success
	if _, err := c.CreateTenant(ctx, user, domain.Tenant{Name: "x"}); !errors.Is(err, domain.ErrForbidden) {
		t.Fatalf("expected ErrForbidden, got %v", err)
	}
	if _, err := c.CreateTenant(ctx, admin, domain.Tenant{Name: "   "}); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("expected ErrInvalid, got %v", err)
	}
	dbCreate := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "INSERT INTO ep_tenants"},
		{match: "INSERT INTO ep_members"},
		{match: "INSERT INTO ep_audit"},
	}})
	tenant, err := Control{DB: dbCreate}.CreateTenant(ctx, admin, domain.Tenant{Name: "Alpha"})
	if err != nil || tenant.MaxSubscriptions != 100 || tenant.MaxTargets != 100 {
		t.Fatalf("CreateTenant failed: %+v %v", tenant, err)
	}

	// Members (authorized via role lookup + forbidden)
	dbMem := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "SELECT role FROM ep_members", rows: [][]driver.Value{{"viewer"}}},
		{match: "SELECT subject,role FROM ep_members", rows: [][]driver.Value{{"u1", "viewer"}, {"u2", "owner"}}},
		{match: "SELECT role FROM ep_members", rows: nil}, // forbidden
	}})
	mems, err := Control{DB: dbMem}.Members(ctx, user, "t1")
	if err != nil || len(mems) != 2 {
		t.Fatalf("Members failed: %+v %v", mems, err)
	}
	if _, err := (Control{DB: dbMem}).Members(ctx, user, "t1"); !errors.Is(err, domain.ErrForbidden) {
		t.Fatalf("expected ErrForbidden, got %v", err)
	}

	// PutMember: invalid, add, remove last owner blocked, remove non-last owner ok
	if err := c.PutMember(ctx, admin, "t1", domain.Member{Subject: "", Role: "viewer"}, false); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("expected ErrInvalid, got %v", err)
	}
	dbPut := openStubDB(t, &stubHandler{steps: []stubStep{
		// Add member
		{match: "FROM ep_tenants", rows: [][]driver.Value{{"T1", int64(10), int64(10)}}},
		{match: "SELECT role FROM ep_members", rows: nil},
		{match: "INSERT INTO ep_members"},
		{match: "INSERT INTO ep_audit"},
		// Demote last owner -> ErrConflict
		{match: "FROM ep_tenants", rows: [][]driver.Value{{"T1", int64(10), int64(10)}}},
		{match: "SELECT role FROM ep_members", rows: [][]driver.Value{{"owner"}}},
		{match: "SELECT count(*) FROM ep_members", rows: [][]driver.Value{{int64(1)}}},
		// Remove non-last owner -> ok
		{match: "FROM ep_tenants", rows: [][]driver.Value{{"T1", int64(10), int64(10)}}},
		{match: "SELECT role FROM ep_members", rows: [][]driver.Value{{"owner"}}},
		{match: "SELECT count(*) FROM ep_members", rows: [][]driver.Value{{int64(2)}}},
		{match: "DELETE FROM ep_members"},
		{match: "INSERT INTO ep_audit"},
	}})
	if err := (Control{DB: dbPut}).PutMember(ctx, admin, "t1", domain.Member{Subject: "u3", Role: "operator"}, false); err != nil {
		t.Fatalf("PutMember add failed: %v", err)
	}
	if err := (Control{DB: dbPut}).PutMember(ctx, admin, "t1", domain.Member{Subject: "u2", Role: "viewer"}, false); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("expected ErrConflict demoting last owner, got %v", err)
	}
	if err := (Control{DB: dbPut}).PutMember(ctx, admin, "t1", domain.Member{Subject: "u2", Role: "owner"}, true); err != nil {
		t.Fatalf("PutMember remove failed: %v", err)
	}
}

func TestControlTargetsSubscriptionsAndRotate(t *testing.T) {
	ctx := context.Background()
	admin := domain.Principal{Subject: "admin", PlatformAdmin: true}
	validTarget := domain.Target{
		Name:        "Feishu Hook",
		Kind:        "feishu_group",
		Credentials: domain.Credentials{Webhook: "https://open.feishu.cn/open-apis/bot/v2/hook/abc", Secret: "sec"},
	}

	// Targets + SaveTarget (create, quota exceeded, update) + ResolveTarget
	dbT := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "FROM ep_targets", rows: [][]driver.Value{{"tg1", "Feishu Hook", "feishu", int64(1)}}},
		// Create target
		{match: "FROM ep_tenants", rows: [][]driver.Value{{"T1", int64(5), int64(5)}}},
		{match: "SELECT count(*) FROM ep_targets", rows: [][]driver.Value{{int64(1)}}},
		{match: "INSERT INTO ep_targets"},
		{match: "INSERT INTO ep_audit"},
		// Create target quota exceeded
		{match: "FROM ep_tenants", rows: [][]driver.Value{{"T1", int64(5), int64(1)}}},
		{match: "SELECT count(*) FROM ep_targets", rows: [][]driver.Value{{int64(1)}}},
		// Update target
		{match: "FROM ep_tenants", rows: [][]driver.Value{{"T1", int64(5), int64(5)}}},
		{match: "UPDATE ep_targets", affected: 1},
		{match: "INSERT INTO ep_audit"},
	}})
	c := Control{DB: dbT}
	list, err := c.Targets(ctx, admin, "t1")
	if err != nil || len(list) != 1 {
		t.Fatalf("Targets failed: %+v %v", list, err)
	}
	created, err := c.SaveTarget(ctx, admin, "t1", validTarget, true)
	if err != nil || created.ID == "" {
		t.Fatalf("SaveTarget create failed: %+v %v", created, err)
	}
	if _, err := c.SaveTarget(ctx, admin, "t1", validTarget, true); !errors.Is(err, domain.ErrQuota) {
		t.Fatalf("expected ErrQuota, got %v", err)
	}
	created.Version = 1
	created.Credentials = validTarget.Credentials
	if _, err := c.SaveTarget(ctx, admin, "t1", created, false); err != nil {
		t.Fatalf("SaveTarget update failed: %v", err)
	}
	if _, err := c.SaveTarget(ctx, admin, "t1", domain.Target{}, true); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("expected ErrInvalid, got %v", err)
	}

	// ResolveTarget & RotateCredentials
	sealedOld, err := (&secrets.Vault{Current: "k1", Keys: dbT.Vault.Keys}).Seal("t1:tg1", validTarget.Credentials)
	if err != nil {
		t.Fatal(err)
	}
	sealedCur, err := dbT.Vault.Seal("t1:tg2", validTarget.Credentials)
	if err != nil {
		t.Fatal(err)
	}
	dbR := openStubDB(t, &stubHandler{steps: []stubStep{
		// ResolveTarget
		{match: "FROM ep_targets", rows: [][]driver.Value{{"Feishu Hook", "feishu", int64(2), sealedOld}}},
		// RotateCredentials
		{match: "FROM ep_tenants", rows: [][]driver.Value{{"T1", int64(5), int64(5)}}},
		{match: "SELECT id,credentials FROM ep_targets", rows: [][]driver.Value{{"tg1", sealedOld}, {"tg2", sealedCur}}},
		{match: "UPDATE ep_targets", affected: 1},
		{match: "INSERT INTO ep_audit"},
	}})
	cR := Control{DB: dbR}
	resolved, err := cR.ResolveTarget(ctx, "t1", "tg1")
	if err != nil || resolved.Credentials.Webhook != validTarget.Credentials.Webhook {
		t.Fatalf("ResolveTarget failed: %+v %v", resolved, err)
	}
	if err := cR.RotateCredentials(ctx, admin, "t1"); err != nil {
		t.Fatalf("RotateCredentials failed: %v", err)
	}

	// Subscriptions, RoomSubscriptions, SaveSubscription (create, quota, update disabled)
	polRaw, _ := json.Marshal(domain.DefaultPolicy())
	now := time.Now().UTC()
	dbS := openStubDB(t, &stubHandler{steps: []stubStep{
		// Subscriptions
		{match: "FROM ep_subscriptions", rows: [][]driver.Value{{"t1", "s1", int64(123), true, polRaw, int64(1), now}}},
		{match: "FROM ep_subscription_targets", rows: [][]driver.Value{{"tg1"}}},
		// RoomSubscriptions
		{match: "FROM ep_subscriptions", rows: [][]driver.Value{{"t1", "s1", int64(123), true, polRaw, int64(1), now}}},
		{match: "FROM ep_subscription_targets", rows: [][]driver.Value{{"tg1"}}},
		// SaveSubscription create
		{match: "FROM ep_tenants", rows: [][]driver.Value{{"T1", int64(5), int64(5)}}},
		{match: "SELECT count(*) FROM ep_subscriptions", rows: [][]driver.Value{{int64(0)}}},
		{match: "INSERT INTO ep_subscriptions", rows: [][]driver.Value{{now}}},
		{match: "INSERT INTO ep_subscription_targets"},
		{match: "INSERT INTO ep_audit"},
		// SaveSubscription quota
		{match: "FROM ep_tenants", rows: [][]driver.Value{{"T1", int64(1), int64(5)}}},
		{match: "SELECT count(*) FROM ep_subscriptions", rows: [][]driver.Value{{int64(1)}}},
		// SaveSubscription update disabled
		{match: "FROM ep_tenants", rows: [][]driver.Value{{"T1", int64(5), int64(5)}}},
		{match: "UPDATE ep_subscriptions", affected: 1},
		{match: "DELETE FROM ep_subscription_targets"},
		{match: "INSERT INTO ep_subscription_targets"},
		{match: "UPDATE ep_jobs SET state='disabled'"},
		{match: "INSERT INTO ep_audit"},
	}})
	cS := Control{DB: dbS}
	subs, err := cS.Subscriptions(ctx, admin, "t1")
	if err != nil || len(subs) != 1 || len(subs[0].TargetIDs) != 1 {
		t.Fatalf("Subscriptions failed: %+v %v", subs, err)
	}
	rsubs, err := cS.RoomSubscriptions(ctx, 123)
	if err != nil || len(rsubs) != 1 {
		t.Fatalf("RoomSubscriptions failed: %+v %v", rsubs, err)
	}
	sub := domain.Subscription{RoomID: 123, Enabled: true, Policy: domain.DefaultPolicy(), TargetIDs: []string{"tg1"}}
	saved, err := cS.SaveSubscription(ctx, admin, "t1", sub, true)
	if err != nil || saved.ID == "" {
		t.Fatalf("SaveSubscription create failed: %+v %v", saved, err)
	}
	if _, err := cS.SaveSubscription(ctx, admin, "t1", sub, true); !errors.Is(err, domain.ErrQuota) {
		t.Fatalf("expected ErrQuota, got %v", err)
	}
	saved.Enabled = false
	saved.Version = 1
	if _, err := cS.SaveSubscription(ctx, admin, "t1", saved, false); err != nil {
		t.Fatalf("SaveSubscription update failed: %v", err)
	}
}

func TestEventsStoreAllMethods(t *testing.T) {
	ctx := context.Background()
	prevObs := monitor.Observation{RoomID: 100, Live: false, Title: "old"}
	prevObsRaw, _ := json.Marshal(prevObs)
	liveObs := monitor.Observation{RoomID: 100, Live: true, Title: "live!", Start: "2027-01-01 10:00:00", At: time.Now().UnixMilli()}
	liveObsRaw, _ := json.Marshal(liveObs)
	ev := domain.Event{
		SpecVersion: "1.0", ID: EventID(100, "s1", "live.started.v1"),
		Source: "/bilibili/rooms", Type: "live.started.v1", Time: time.Now().UTC(),
		DataContentType: "application/json",
		Data:            domain.EventData{SchemaVersion: 1, RequestedRoom: 100, SessionKey: "s1", Observation: liveObs},
	}
	evRaw, _ := json.Marshal(ev)

	db := openStubDB(t, &stubHandler{steps: []stubStep{
		// Rooms
		{match: "SELECT DISTINCT room", rows: [][]driver.Value{{int64(100)}, {int64(200)}}},
		// Acquire true
		{match: "INSERT INTO ep_rooms"},
		{match: "UPDATE ep_rooms SET owner", affected: 1},
		// Acquire false
		{match: "INSERT INTO ep_rooms"},
		{match: "UPDATE ep_rooms SET owner", affected: 0},
		// Delay
		{match: "UPDATE ep_rooms SET next_probe", affected: 1},
		// Observe: offline -> live (emits live.started.v1)
		{match: "SELECT observation,session_key FROM ep_rooms", rows: [][]driver.Value{{prevObsRaw, ""}}},
		{match: "INSERT INTO ep_events"},
		{match: "UPDATE ep_rooms SET observation"},
		// Observe: live -> live (no event)
		{match: "SELECT observation,session_key FROM ep_rooms", rows: [][]driver.Value{{liveObsRaw, "2027-01-01 10:00:00"}}},
		{match: "UPDATE ep_rooms SET observation"},
		// Observe: live -> offline (emits live.ended.v1)
		{match: "SELECT observation,session_key FROM ep_rooms", rows: [][]driver.Value{{liveObsRaw, "2027-01-01 10:00:00"}}},
		{match: "INSERT INTO ep_events"},
		{match: "UPDATE ep_rooms SET observation"},
		// PublishBatch
		{match: "SELECT envelope FROM ep_events", rows: [][]driver.Value{{evRaw}}},
		{match: "UPDATE ep_events SET published=true", affected: 1},
		// LiveSnapshots
		{match: "SELECT room,session_key,observation FROM ep_rooms", rows: [][]driver.Value{{int64(100), "s1", liveObsRaw}}},
		// Deadletter
		{match: "INSERT INTO ep_deadletters"},
		// Project
		{match: "INSERT INTO ep_projection_events"},
		// OutboxCount
		{match: "SELECT count(*) FROM ep_events", rows: [][]driver.Value{{int64(7)}}},
		// DueRooms
		{match: "SELECT s.room FROM", rows: [][]driver.Value{{int64(100)}}},
		// Routed
		{match: "SELECT EXISTS", rows: [][]driver.Value{{true}}},
	}})
	e := Events{DB: db}
	rooms, err := e.Rooms(ctx)
	if err != nil || len(rooms) != 2 {
		t.Fatalf("Rooms: %v %v", rooms, err)
	}
	ok, err := e.Acquire(ctx, 100, "w1")
	if err != nil || !ok {
		t.Fatalf("Acquire true: %v %v", ok, err)
	}
	ok, err = e.Acquire(ctx, 100, "w1")
	if err != nil || ok {
		t.Fatalf("Acquire false: %v %v", ok, err)
	}
	if err := e.Delay(ctx, 100, "w1", time.Second); err != nil {
		t.Fatalf("Delay: %v", err)
	}
	if err := e.Observe(ctx, 100, "w1", liveObs, false, time.Second); err != nil {
		t.Fatalf("Observe start: %v", err)
	}
	changedObs := liveObs
	changedObs.Title = "new title"
	if err := e.Observe(ctx, 100, "w1", changedObs, false, time.Second); err != nil {
		t.Fatalf("Observe changed: %v", err)
	}
	if err := e.Observe(ctx, 100, "w1", prevObs, false, time.Second); err != nil {
		t.Fatalf("Observe end: %v", err)
	}
	published := 0
	if err := e.PublishBatch(ctx, func(context.Context, domain.Event) error { published++; return nil }); err != nil || published != 1 {
		t.Fatalf("PublishBatch: %d %v", published, err)
	}
	snaps, err := e.LiveSnapshots(ctx)
	if err != nil || len(snaps) != 1 {
		t.Fatalf("LiveSnapshots: %+v %v", snaps, err)
	}
	if err := e.Deadletter(ctx, "notifications", ev.ID, "bad"); err != nil {
		t.Fatalf("Deadletter: %v", err)
	}
	if err := e.Project(ctx, ev); err != nil {
		t.Fatalf("Project: %v", err)
	}
	n, err := e.OutboxCount(ctx)
	if err != nil || n != 7 {
		t.Fatalf("OutboxCount: %d %v", n, err)
	}
	due, err := e.DueRooms(ctx)
	if err != nil || len(due) != 1 {
		t.Fatalf("DueRooms: %v %v", due, err)
	}
	routed, err := e.Routed(ctx, ev.ID)
	if err != nil || !routed {
		t.Fatalf("Routed: %v %v", routed, err)
	}
	// Cleanup (7 deletes)
	dbClean := openStubDB(t, &stubHandler{})
	if err := (Events{DB: dbClean}).Cleanup(ctx, 30); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
}

func TestNotificationsProjectionsAndImportLegacy(t *testing.T) {
	ctx := context.Background()
	admin := domain.Principal{Subject: "admin", PlatformAdmin: true}
	now := time.Now().UTC()
	liveObs := monitor.Observation{RoomID: 100, Live: true, Title: "live!", Start: "2027-01-01 10:00:00", At: now.UnixMilli()}
	ev := domain.Event{
		SpecVersion: "1.0", ID: EventID(100, "s1", "live.started.v1"),
		Source: "/bilibili/rooms", Type: "live.started.v1", Time: now,
		DataContentType: "application/json",
		Data:            domain.EventData{SchemaVersion: 1, RequestedRoom: 100, SessionKey: "s1", Observation: liveObs},
	}
	evRaw, _ := json.Marshal(ev)

	// Notifications
	dbN := openStubDB(t, &stubHandler{steps: []stubStep{
		// Route
		{match: "INSERT INTO ep_consumed", affected: 1},
		{match: "INSERT INTO ep_jobs", affected: 1},
		// Claim
		{match: "UPDATE ep_jobs SET state='expired'"},
		{match: "SELECT j.id", rows: [][]driver.Value{{"j1", "t1", "s1", "tg1", ev.ID, "hi", int64(0), now.Add(time.Hour), now, "", ""}}},
		{match: "UPDATE ep_jobs SET state='sending'", affected: 1},
		// Finish sent
		{match: "UPDATE ep_jobs SET state=$3", affected: 1},
		// Finish retry
		{match: "UPDATE ep_jobs SET state=$3", affected: 1},
		// Finish failed (attempts >= 5)
		{match: "UPDATE ep_jobs SET state=$3", affected: 1},
		// AllSent
		{match: "SELECT count(*) FROM ep_jobs", rows: [][]driver.Value{{int64(1)}}},
		// Jobs
		{match: "SELECT id,subscription_id", rows: [][]driver.Value{{"j1", "s1", "tg1", ev.ID, "sent", int64(1), now.Add(time.Hour), now, int64(50)}}},
		// Retry
		{match: "UPDATE ep_jobs SET state='pending'", affected: 1},
		{match: "INSERT INTO ep_audit"},
		// Counts
		{match: "SELECT state,count(*) FROM ep_jobs", rows: [][]driver.Value{{"sent", int64(3)}, {"failed", int64(1)}}},
	}})
	n := Notifications{DB: dbN}
	allDayPol := domain.Policy{Timezone: "Asia/Shanghai", Weekdays: []int{1, 2, 3, 4, 5, 6, 7}, Start: "00:00", End: "24:00", IntervalSeconds: 60, NotifiedSeconds: 300, TTLMinutes: 30}
	sub := domain.Subscription{TenantID: "t1", ID: "s1", RoomID: 100, Enabled: true, Policy: allDayPol, TargetIDs: []string{"tg1"}}
	if err := n.Route(ctx, ev, []domain.Subscription{sub}, false); err != nil {
		t.Fatalf("Route: %v", err)
	}
	job, err := n.Claim(ctx, "w1")
	if err != nil || job == nil || job.ID != "j1" {
		t.Fatalf("Claim: %+v %v", job, err)
	}
	if err := n.Finish(ctx, *job, nil); err != nil {
		t.Fatalf("Finish sent: %v", err)
	}
	if err := n.Finish(ctx, *job, errors.New("temp")); err != nil {
		t.Fatalf("Finish retry: %v", err)
	}
	job.Attempts = 5
	if err := n.Finish(ctx, *job, errors.New("perm")); err != nil {
		t.Fatalf("Finish failed: %v", err)
	}
	allSent, err := n.AllSent(ctx, sub, ev.ID)
	if err != nil || !allSent {
		t.Fatalf("AllSent: %v %v", allSent, err)
	}
	jobs, err := n.Jobs(ctx, admin, "t1")
	if err != nil || len(jobs) != 1 {
		t.Fatalf("Jobs: %+v %v", jobs, err)
	}
	if err := n.Retry(ctx, admin, "t1", "j1"); err != nil {
		t.Fatalf("Retry: %v", err)
	}
	counts, err := n.Counts(ctx)
	if err != nil || counts["sent"] != 3 {
		t.Fatalf("Counts: %+v %v", counts, err)
	}

	// Projections
	dbP := openStubDB(t, &stubHandler{steps: []stubStep{
		// Statistics
		{match: "WITH visible", rows: [][]driver.Value{{int64(4), float64(3600)}}},
		{match: "SELECT state,count(*)", rows: [][]driver.Value{{"sent", int64(4)}}},
		{match: "SELECT avg(", rows: [][]driver.Value{{float64(120.5)}}},
		// RequestReplay
		{match: "FROM ep_tenants", rows: [][]driver.Value{{"T1", int64(5), int64(5)}}},
		{match: "SELECT count(*) FROM ep_replays", rows: [][]driver.Value{{int64(0)}}},
		{match: "INSERT INTO ep_replays"},
		{match: "INSERT INTO ep_audit"},
		// Replays
		{match: "SELECT id,from_at", rows: [][]driver.Value{{"r1", now.Add(-time.Hour), now, "completed", int64(2)}}},
		// RebuildNext
		{match: "SELECT id,tenant_id,from_at,to_at FROM ep_replays", rows: [][]driver.Value{{"r1", "t1", now.Add(-time.Hour), now}}},
		{match: "SELECT DISTINCT ev.envelope", rows: [][]driver.Value{{evRaw}}},
		{match: "INSERT INTO ep_projection_events"},
		{match: "UPDATE ep_replays SET state='completed'"},
		// RebuildNext empty
		{match: "SELECT id,tenant_id,from_at,to_at FROM ep_replays", rows: nil},
	}})
	p := Projections{DB: dbP}
	stats, err := p.Statistics(ctx, admin, "t1")
	if err != nil || stats.Sessions != 4 || stats.Notifications["sent"] != 4 {
		t.Fatalf("Statistics: %+v %v", stats, err)
	}
	rep, err := p.RequestReplay(ctx, admin, "t1", now.Add(-time.Hour), now, 30)
	if err != nil || rep.ID == "" {
		t.Fatalf("RequestReplay: %+v %v", rep, err)
	}
	if _, err := p.RequestReplay(ctx, admin, "t1", now, now.Add(-time.Hour), 30); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for bad range, got %v", err)
	}
	reps, err := p.Replays(ctx, admin, "t1")
	if err != nil || len(reps) != 1 {
		t.Fatalf("Replays: %+v %v", reps, err)
	}
	if err := p.RebuildNext(ctx); err != nil {
		t.Fatalf("RebuildNext: %v", err)
	}
	if err := p.RebuildNext(ctx); err != nil {
		t.Fatalf("RebuildNext empty: %v", err)
	}

	// ImportLegacy: invalid, fresh, already imported, conflict
	snap := LegacySnapshot{
		SourceID:     "src-1",
		Owner:        "owner-1",
		Subscription: domain.Subscription{RoomID: 100, Enabled: true, Policy: domain.DefaultPolicy(), TargetIDs: []string{"legacy-target"}},
		Target:       domain.Target{Name: "Legacy", Kind: "feishu_group", Credentials: domain.Credentials{Webhook: "https://open.feishu.cn/open-apis/bot/v2/hook/xyz", Secret: "sec"}},
		Observation:  liveObs,
		SessionKey:   "s1",
		Jobs: []LegacyJob{{
			Notice:   monitor.Notice{Observation: liveObs, Key: "s1"},
			State:    "sent",
			Attempts: 1,
			Next:     now,
			Expires:  now.Add(time.Hour),
		}},
	}
	dbImp := openStubDB(t, &stubHandler{steps: []stubStep{
		// Fresh import
		{match: "pg_advisory_xact_lock"},
		{match: "SELECT source_id FROM ep_imports", rows: nil},
		{match: "INSERT INTO ep_tenants"},
		{match: "INSERT INTO ep_members"},
		{match: "INSERT INTO ep_targets"},
		{match: "INSERT INTO ep_subscriptions"},
		{match: "INSERT INTO ep_subscription_targets"},
		{match: "INSERT INTO ep_rooms"},
		{match: "INSERT INTO ep_events"},
		{match: "INSERT INTO ep_consumed"},
		{match: "INSERT INTO ep_jobs"},
		{match: "INSERT INTO ep_imports"},
		{match: "INSERT INTO ep_audit"},
		// Already imported same source
		{match: "pg_advisory_xact_lock"},
		{match: "SELECT source_id FROM ep_imports", rows: [][]driver.Value{{"src-1"}}},
		// Conflict different source
		{match: "pg_advisory_xact_lock"},
		{match: "SELECT source_id FROM ep_imports", rows: [][]driver.Value{{"other-src"}}},
	}})
	if _, err := dbImp.ImportLegacy(ctx, LegacySnapshot{}); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("expected ErrInvalid, got %v", err)
	}
	rpt, err := dbImp.ImportLegacy(ctx, snap)
	if err != nil || rpt.AlreadyImported || rpt.Jobs != 1 {
		t.Fatalf("ImportLegacy fresh: %+v %v", rpt, err)
	}
	rpt, err = dbImp.ImportLegacy(ctx, snap)
	if err != nil || !rpt.AlreadyImported {
		t.Fatalf("ImportLegacy idempotent: %+v %v", rpt, err)
	}
	if _, err := dbImp.ImportLegacy(ctx, snap); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("expected ErrConflict, got %v", err)
	}
}

func TestStoreErrorAndEdgeBranches(t *testing.T) {
	ctx := context.Background()
	admin := domain.Principal{Subject: "admin", PlatformAdmin: true}
	now := time.Now().UTC()
	boom := errors.New("db boom")

	// Control query errors
	dbErr := openStubDB(t, &stubHandler{fallback: func(string, []driver.NamedValue) (stubStep, bool) {
		return stubStep{err: boom}, true
	}})
	c := Control{DB: dbErr}
	if _, err := c.Tenants(ctx, admin); err == nil {
		t.Fatal("expected err")
	}
	if _, err := c.Members(ctx, admin, "t1"); err == nil {
		t.Fatal("expected err")
	}
	if _, err := c.Targets(ctx, admin, "t1"); err == nil {
		t.Fatal("expected err")
	}
	if _, err := c.Subscriptions(ctx, admin, "t1"); err == nil {
		t.Fatal("expected err")
	}
	if _, err := c.ResolveTarget(ctx, "t1", "tg1"); err == nil {
		t.Fatal("expected err")
	}
	if err := c.RotateCredentials(ctx, admin, "t1"); err == nil {
		t.Fatal("expected err")
	}

	// Events query errors
	e := Events{DB: dbErr}
	if _, err := e.Rooms(ctx); err == nil {
		t.Fatal("expected err")
	}
	if _, err := e.Acquire(ctx, 1, "w"); err == nil {
		t.Fatal("expected err")
	}
	if err := e.Delay(ctx, 1, "w", time.Second); err == nil {
		t.Fatal("expected err")
	}
	if err := e.Observe(ctx, 1, "w", monitor.Observation{RoomID: 1}, false, time.Second); err == nil {
		t.Fatal("expected err")
	}
	if err := e.PublishBatch(ctx, func(context.Context, domain.Event) error { return nil }); err == nil {
		t.Fatal("expected err")
	}
	if _, err := e.LiveSnapshots(ctx); err == nil {
		t.Fatal("expected err")
	}
	if err := e.Deadletter(ctx, "c", "id", "r"); err == nil {
		t.Fatal("expected err")
	}
	if _, err := e.OutboxCount(ctx); err == nil {
		t.Fatal("expected err")
	}
	if _, err := e.DueRooms(ctx); err == nil {
		t.Fatal("expected err")
	}
	if _, err := e.Routed(ctx, "id"); err == nil {
		t.Fatal("expected err")
	}
	if err := e.Cleanup(ctx, 30); err == nil {
		t.Fatal("expected err")
	}

	// Notifications query errors & duplicate route / claim no rows
	n := Notifications{DB: dbErr}
	if _, err := n.Claim(ctx, "w"); err == nil {
		t.Fatal("expected err")
	}
	if _, err := n.Jobs(ctx, admin, "t1"); err == nil {
		t.Fatal("expected err")
	}
	if err := n.Retry(ctx, admin, "t1", "j1"); err == nil {
		t.Fatal("expected err")
	}
	if _, err := n.Counts(ctx); err == nil {
		t.Fatal("expected err")
	}
	dbDup := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "INSERT INTO ep_consumed", affected: 0},
		{match: "UPDATE ep_jobs SET state='expired'"},
		{match: "SELECT j.id", rows: nil},
	}})
	ev := domain.Event{SpecVersion: "1.0", ID: "ev1", Source: "/bilibili/rooms", Type: "live.started.v1", Time: now, Data: domain.EventData{SchemaVersion: 1, RequestedRoom: 100, SessionKey: "s1"}}
	if err := (Notifications{DB: dbDup}).Route(ctx, ev, nil, false); err != nil {
		t.Fatalf("Route dup: %v", err)
	}
	if job, err := (Notifications{DB: dbDup}).Claim(ctx, "w1"); err != nil || job != nil {
		t.Fatalf("Claim empty: %+v %v", job, err)
	}

	// Projections errors + too many pending replays + range_too_large
	p := Projections{DB: dbErr}
	if _, err := p.Statistics(ctx, admin, "t1"); err == nil {
		t.Fatal("expected err")
	}
	if _, err := p.Replays(ctx, admin, "t1"); err == nil {
		t.Fatal("expected err")
	}
	if err := p.RebuildNext(ctx); err == nil {
		t.Fatal("expected err")
	}
	dbPend := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "FROM ep_tenants", rows: [][]driver.Value{{"T1", int64(5), int64(5)}}},
		{match: "SELECT count(*) FROM ep_replays", rows: [][]driver.Value{{int64(5)}}},
	}})
	if _, err := (Projections{DB: dbPend}).RequestReplay(ctx, admin, "t1", now.Add(-time.Hour), now, 30); !errors.Is(err, domain.ErrQuota) {
		t.Fatalf("expected ErrQuota for too many replays, got %v", err)
	}
}

func TestStoreAdditionalEdgeCases(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	ev := domain.Event{SpecVersion: "1.0", ID: "ev-x", Source: "/bilibili/rooms", Type: "live.started.v1", Time: now, Data: domain.EventData{SchemaVersion: 1, RequestedRoom: 100, SessionKey: "s1"}}
	evRaw, _ := json.Marshal(ev)

	// PublishBatch returns publish callback error
	dbPubErr := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "SELECT envelope FROM ep_events", rows: [][]driver.Value{{evRaw}}},
	}})
	if err := (Events{DB: dbPubErr}).PublishBatch(ctx, func(context.Context, domain.Event) error { return errors.New("kafka down") }); err == nil {
		t.Fatal("expected publish error")
	}

	// RebuildNext > 10000 events marks range_too_large
	manyRows := make([][]driver.Value, 10001)
	for i := range manyRows {
		manyRows[i] = []driver.Value{evRaw}
	}
	dbTooLarge := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "SELECT id,tenant_id,from_at,to_at FROM ep_replays", rows: [][]driver.Value{{"r-big", "t1", now.Add(-time.Hour), now}}},
		{match: "SELECT DISTINCT ev.envelope", rows: manyRows},
		{match: "UPDATE ep_replays SET state='range_too_large'"},
	}})
	if err := (Projections{DB: dbTooLarge}).RebuildNext(ctx); err != nil {
		t.Fatalf("RebuildNext range_too_large: %v", err)
	}

	// ImportLegacy invalid job state returns ErrInvalid
	liveObs := monitor.Observation{RoomID: 100, Live: true, Start: "2027-01-01 10:00:00", At: now.UnixMilli()}
	badSnap := LegacySnapshot{
		SourceID:     "src-bad",
		Owner:        "owner-1",
		Subscription: domain.Subscription{RoomID: 100, Enabled: true, Policy: domain.DefaultPolicy(), TargetIDs: []string{"legacy-target"}},
		Target:       domain.Target{Name: "Legacy", Kind: "feishu_group", Credentials: domain.Credentials{Webhook: "https://open.feishu.cn/open-apis/bot/v2/hook/xyz", Secret: "sec"}},
		Observation:  liveObs,
		SessionKey:   "s1",
		Jobs:         []LegacyJob{{Notice: monitor.Notice{Observation: liveObs, Key: "s1"}, State: "bogus"}},
	}
	dbBadImp := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "pg_advisory_xact_lock"},
		{match: "SELECT source_id FROM ep_imports", rows: nil},
	}})
	if _, err := dbBadImp.ImportLegacy(ctx, badSnap); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for bogus job state, got %v", err)
	}
}
