package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"testing"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/domain"
	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/monitor"
)

func TestStoreTopUpBatch6(t *testing.T) {
	ctx := context.Background()
	admin := domain.Principal{Subject: "admin", PlatformAdmin: true}
	boom := errors.New("db fail")

	// 1. SaveTarget update version conflict (affected=0)
	dbConf := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "FROM ep_tenants", rows: [][]driver.Value{{"T1", int64(5), int64(5)}}},
		{match: "UPDATE ep_targets", affected: 0},
	}})
	tg := domain.Target{ID: "tg1", Name: "Hook", Kind: "feishu_group", Version: 1, Credentials: domain.Credentials{Webhook: "https://open.feishu.cn/open-apis/bot/v2/hook/abc", Secret: "s"}}
	if _, err := (Control{DB: dbConf}).SaveTarget(ctx, admin, "t1", tg, false); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("expected ErrConflict on SaveTarget version mismatch, got %v", err)
	}

	// 2. SaveSubscription invalid room / target count mismatch
	if _, err := (Control{DB: dbConf}).SaveSubscription(ctx, admin, "t1", domain.Subscription{RoomID: 0}, true); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for room 0, got %v", err)
	}
	dbSubTarget := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "FROM ep_tenants", rows: [][]driver.Value{{"T1", int64(5), int64(5)}}},
		{match: "SELECT count(*) FROM ep_subscriptions", rows: [][]driver.Value{{int64(0)}}},
		{match: "SELECT count(*) FROM ep_targets", rows: [][]driver.Value{{int64(0)}}},
	}})
	sub := domain.Subscription{RoomID: 1616, Enabled: true, TargetIDs: []string{"tg-missing"}, Policy: domain.DefaultPolicy()}
	if _, err := (Control{DB: dbSubTarget}).SaveSubscription(ctx, admin, "t1", sub, true); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("expected ErrInvalid for missing target, got %v", err)
	}

	// 3. Notifications.Finish: sent, non-retryable, expired, retryable
	for _, tc := range []struct {
		name string
		job  domain.Job
		err  error
	}{
		{"sent_ok", domain.Job{ID: "j1", TenantID: "t1", Attempts: 1, Expires: time.Now().Add(time.Hour)}, nil},
		{"non_retryable", domain.Job{ID: "j2", TenantID: "t1", Attempts: 1, Expires: time.Now().Add(time.Hour)}, &monitor.RemoteError{Service: "Feishu", Code: "19021", Retry: false}},
		{"expired", domain.Job{ID: "j3", TenantID: "t1", Attempts: 1, Expires: time.Now().Add(-time.Hour)}, boom},
		{"retryable", domain.Job{ID: "j4", TenantID: "t1", Attempts: 1, Expires: time.Now().Add(time.Hour)}, boom},
	} {
		dbF := openStubDB(t, &stubHandler{steps: []stubStep{{match: "UPDATE ep_jobs", affected: 1}}})
		if err := (Notifications{DB: dbF}).Finish(ctx, tc.job, tc.err); err != nil {
			t.Fatalf("Finish(%s) failed: %v", tc.name, err)
		}
	}

	// 4. ImportLegacy idempotent already-imported + conflict paths
	snap := LegacySnapshot{
		SourceID:     "sqlite:dup",
		Owner:        "o1",
		Subscription: domain.Subscription{RoomID: 1616, Enabled: false, TargetIDs: []string{"legacy-target"}, Policy: domain.DefaultPolicy()},
		Target:       tg,
	}
	dbImp := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "pg_advisory_xact_lock", affected: 0},
		{match: "FROM ep_imports", rows: [][]driver.Value{{"sqlite:dup"}}},
	}})
	rep, err := dbImp.ImportLegacy(ctx, snap)
	if err != nil || !rep.AlreadyImported || rep.SourceID != "sqlite:dup" {
		t.Fatalf("expected AlreadyImported, got %+v err=%v", rep, err)
	}
	dbImpConf := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "pg_advisory_xact_lock", affected: 0},
		{match: "FROM ep_imports", rows: [][]driver.Value{{"sqlite:other"}}},
	}})
	if _, err := dbImpConf.ImportLegacy(ctx, snap); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("expected ErrConflict on mismatched source_id, got %v", err)
	}

	// 5. Projections.Statistics & RequestReplay
	dbStat := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "WITH visible AS", rows: [][]driver.Value{{int64(2), float64(3600)}}},
		{match: "FROM ep_jobs WHERE tenant_id=$1 GROUP BY state", rows: [][]driver.Value{{"sent", int64(5)}, {"failed", int64(1)}}},
		{match: "avg(extract(epoch", rows: [][]driver.Value{{float64(120.5)}}},
	}})
	st, err := (Projections{DB: dbStat}).Statistics(ctx, admin, "t1")
	if err != nil || st.Sessions != 2 || st.Notifications["sent"] != 5 {
		t.Fatalf("Statistics failed: %+v err=%v", st, err)
	}
	if _, err := (Projections{DB: dbStat}).RequestReplay(ctx, admin, "t1", time.Now(), time.Now().Add(-time.Hour), 10); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for inverted replay window, got %v", err)
	}
	dbReplay := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "FROM ep_tenants", rows: [][]driver.Value{{"T1", int64(5), int64(5)}}},
		{match: "FROM ep_replays", rows: [][]driver.Value{{int64(0)}}},
		{match: "INSERT INTO ep_replays", affected: 1},
		{match: "INSERT INTO ep_audit", affected: 1},
	}})
	if _, err := (Projections{DB: dbReplay}).RequestReplay(ctx, admin, "t1", time.Now().Add(-2*time.Hour), time.Now().Add(-time.Hour), 10); err != nil {
		t.Fatalf("RequestReplay failed: %v", err)
	}

	// 6. Events.Cleanup
	dbMaint := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "DELETE FROM ep_jobs", affected: 1},
		{match: "DELETE FROM ep_projection_events", affected: 1},
		{match: "DELETE FROM ep_events", affected: 1},
		{match: "DELETE FROM ep_consumed", affected: 1},
		{match: "DELETE FROM ep_deadletters", affected: 1},
		{match: "DELETE FROM ep_replays", affected: 1},
		{match: "DELETE FROM ep_audit", affected: 1},
	}})
	if err := (Events{DB: dbMaint}).Cleanup(ctx, 30); err != nil {
		t.Fatalf("Events.Cleanup failed: %v", err)
	}
}
