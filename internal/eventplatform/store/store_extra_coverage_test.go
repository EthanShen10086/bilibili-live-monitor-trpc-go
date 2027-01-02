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

func TestStoreErrorBranchesExtra(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("db error")
	admin := domain.Principal{Subject: "admin", PlatformAdmin: true}

	// Open with unreachable DSN fails
	shortCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	if _, err := Open(shortCtx, "postgres://u:p@127.0.0.1:1/db?sslmode=disable", newStubVault(t)); err == nil {
		t.Fatal("expected Open error for unreachable postgres")
	}

	// Control error branches
	t.Run("control_errors", func(t *testing.T) {
		db := openStubDB(t, &stubHandler{fallback: func(string, []driver.NamedValue) (stubStep, bool) {
			return stubStep{err: boom}, true
		}})
		c := Control{DB: db}
		if _, err := c.CreateTenant(ctx, admin, domain.Tenant{Name: "t1"}); err == nil {
			t.Fatal("expected CreateTenant error")
		}
		if err := c.PutMember(ctx, admin, "t1", domain.Member{Subject: "sub2", Role: "viewer"}, false); err == nil {
			t.Fatal("expected PutMember error")
		}
		if _, err := c.Targets(ctx, admin, "t1"); err == nil {
			t.Fatal("expected Targets error")
		}
		if _, err := c.SaveTarget(ctx, admin, "t1", domain.Target{Name: "n", Kind: "feishu_group", Credentials: domain.Credentials{Webhook: "https://open.feishu.cn/open-apis/bot/v2/hook/abc", Secret: "s"}}, true); err == nil {
			t.Fatal("expected SaveTarget error")
		}
		if _, err := c.Subscriptions(ctx, admin, "t1"); err == nil {
			t.Fatal("expected Subscriptions error")
		}
		if _, err := c.SaveSubscription(ctx, admin, "t1", domain.Subscription{RoomID: 1, TargetIDs: []string{"tg1"}, Policy: domain.DefaultPolicy()}, true); err == nil {
			t.Fatal("expected SaveSubscription error")
		}
		if err := c.RotateCredentials(ctx, admin, "t1"); err == nil {
			t.Fatal("expected RotateCredentials error")
		}
		if _, err := c.RoomSubscriptions(ctx, 1); err == nil {
			t.Fatal("expected RoomSubscriptions error")
		}
	})

	// Events error branches
	t.Run("events_errors", func(t *testing.T) {
		db := openStubDB(t, &stubHandler{fallback: func(string, []driver.NamedValue) (stubStep, bool) {
			return stubStep{err: boom}, true
		}})
		ev := Events{DB: db}
		if _, err := ev.DueRooms(ctx); err == nil {
			t.Fatal("expected DueRooms error")
		}
		if _, err := ev.Acquire(ctx, 1, "owner"); err == nil {
			t.Fatal("expected Acquire error")
		}
		if err := ev.Observe(ctx, 1, "owner", monitor.Observation{RoomID: 1, Live: true}, false, time.Second); err == nil {
			t.Fatal("expected Observe error")
		}
		if err := ev.PublishBatch(ctx, func(context.Context, domain.Event) error { return nil }); err == nil {
			t.Fatal("expected PublishBatch error")
		}
		if _, err := ev.LiveSnapshots(ctx); err == nil {
			t.Fatal("expected LiveSnapshots error")
		}
		if err := ev.Project(ctx, domain.Event{ID: "e1", Type: "live.started.v1"}); err == nil {
			t.Fatal("expected Project error")
		}
		if err := ev.Deadletter(ctx, "router", "e1", "bad"); err == nil {
			t.Fatal("expected Deadletter error")
		}
	})

	// Notifications & Projections & Import error branches
	t.Run("notifications_projections_import_errors", func(t *testing.T) {
		db := openStubDB(t, &stubHandler{fallback: func(string, []driver.NamedValue) (stubStep, bool) {
			return stubStep{err: boom}, true
		}})
		n := Notifications{DB: db}
		if err := n.Route(ctx, domain.Event{ID: "e1", Type: "live.started.v1", Time: time.Now()}, []domain.Subscription{{ID: "s1", TenantID: "t1", TargetIDs: []string{"tg1"}, Policy: domain.DefaultPolicy()}}, false); err == nil {
			t.Fatal("expected Route error")
		}
		if _, err := n.Claim(ctx, "owner"); err == nil {
			t.Fatal("expected Claim error")
		}
		if err := n.Finish(ctx, domain.Job{ID: "j1", TenantID: "t1", Attempts: 1, Expires: time.Now().Add(time.Hour)}, boom); err == nil {
			t.Fatal("expected Finish error")
		}
		if _, err := n.Jobs(ctx, admin, "t1"); err == nil {
			t.Fatal("expected Jobs error")
		}
		if err := n.Retry(ctx, admin, "t1", "j1"); err == nil {
			t.Fatal("expected Retry error")
		}
		if _, err := n.AllSent(ctx, domain.Subscription{ID: "s1", TargetIDs: []string{"tg1"}}, "e1"); err == nil {
			t.Fatal("expected AllSent error")
		}

		p := Projections{DB: db}
		if _, err := p.Statistics(ctx, admin, "t1"); err == nil {
			t.Fatal("expected Statistics error")
		}
		if _, err := p.RequestReplay(ctx, admin, "t1", time.Now().Add(-time.Hour), time.Now(), 10); err == nil {
			t.Fatal("expected RequestReplay error")
		}
		if _, err := p.Replays(ctx, admin, "t1"); err == nil {
			t.Fatal("expected Replays error")
		}
		if err := p.RebuildNext(ctx); err == nil {
			t.Fatal("expected RebuildNext error")
		}

		if _, err := db.ImportLegacy(ctx, LegacySnapshot{SourceID: "s1", Owner: "o1"}); err == nil {
			t.Fatal("expected ImportLegacy error")
		}
		if err := db.Migrate(ctx); err == nil {
			t.Fatal("expected Migrate error")
		}
	})
}
