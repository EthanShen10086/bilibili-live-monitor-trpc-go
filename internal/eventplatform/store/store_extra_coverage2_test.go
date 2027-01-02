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

func TestStoreEdgePathsBatch5(t *testing.T) {
	ctx := context.Background()

	// 1. Events.Observe: live with empty start (generates local session key) & offline without active session
	dbObs := openStubDB(t, &stubHandler{steps: []stubStep{
		// Live with empty Start -> generates <room>:local:<id>
		{match: "FROM ep_rooms", rows: [][]driver.Value{{[]byte("{}"), ""}}},
		{match: "INSERT INTO ep_events"},
		{match: "UPDATE ep_rooms", affected: 1},
		// Already live with empty session -> missing live session error
		{match: "FROM ep_rooms", rows: [][]driver.Value{{[]byte("{\"live\":true}"), ""}}},
	}})
	ev := Events{DB: dbObs}
	if err := ev.Observe(ctx, 1616, "owner", monitor.Observation{RoomID: 1616, Live: true, Start: "", Title: "hi", At: time.Now().UnixMilli()}, false, time.Minute); err != nil {
		t.Fatalf("Observe live empty start failed: %v", err)
	}
	if err := ev.Observe(ctx, 1616, "owner", monitor.Observation{RoomID: 1616, Live: true, At: time.Now().UnixMilli()}, false, time.Minute); err == nil {
		t.Fatal("expected missing live session error")
	}

	// 2. Events.PublishBatch: corrupt JSON payload & publish callback error
	dbPub := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "FROM ep_events", rows: [][]driver.Value{{"e1", []byte("{not-json")}}},
	}})
	if err := (Events{DB: dbPub}).PublishBatch(ctx, func(context.Context, domain.Event) error { return nil }); err == nil {
		t.Fatal("expected PublishBatch json error")
	}
	validRaw := []byte("{\"specversion\":\"1.0\",\"id\":\"e1\",\"source\":\"/bilibili/rooms\",\"type\":\"live.started.v1\",\"time\":\"2027-01-01T00:00:00Z\",\"data\":{\"schema_version\":1,\"requested_room\":1616,\"session_key\":\"k1\"}}")
	dbPub2 := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "FROM ep_events", rows: [][]driver.Value{{"e1", validRaw}}},
	}})
	if err := (Events{DB: dbPub2}).PublishBatch(ctx, func(context.Context, domain.Event) error { return errors.New("kafka down") }); err == nil {
		t.Fatal("expected PublishBatch publish error")
	}

	// 3. Notifications.Route: non-started event ignored, disabled sub skipped, expired TTL sets state=expired
	dbN := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "INSERT INTO ep_notification_jobs"},
	}})
	n := Notifications{DB: dbN}
	if err := n.Route(ctx, domain.Event{SpecVersion: "1.0", ID: "e1", Source: "/bilibili/rooms", Type: "live.ended.v1", Time: time.Now(), Data: domain.EventData{SchemaVersion: 1, RequestedRoom: 1616, SessionKey: "k1"}}, nil, false); err != nil {
		t.Fatalf("Route non-started event should return nil, got %v", err)
	}
	pol := domain.DefaultPolicy()
	pol.Weekdays = []int{1, 2, 3, 4, 5, 6, 7}
	pol.Start = "00:00"
	pol.End = "24:00"
	pol.TTLMinutes = 1
	subs := []domain.Subscription{
		{ID: "s-disabled", TenantID: "t1", Enabled: false, TargetIDs: []string{"tg1"}, Policy: pol},
		{ID: "s-expired", TenantID: "t1", Enabled: true, TargetIDs: []string{"tg1"}, Policy: pol},
	}
	oldEv := domain.Event{
		SpecVersion: "1.0",
		ID:          "ev-old",
		Source:      "/bilibili/rooms",
		Type:        "live.started.v1",
		Time:        time.Now().Add(-2 * time.Hour),
		Data:        domain.EventData{SchemaVersion: 1, RequestedRoom: 1616, SessionKey: "k-old"},
	}
	if err := n.Route(ctx, oldEv, subs, false); err != nil {
		t.Fatalf("Route expired/disabled subs failed: %v", err)
	}

	// 4. Control.Subscriptions bad JSON policy & Control.RotateCredentials bad sealed credential
	admin := domain.Principal{Subject: "admin", PlatformAdmin: true}
	dbBadPol := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "FROM ep_subscriptions", rows: [][]driver.Value{{"t1", "s1", int64(1), true, []byte("{bad-pol"), int64(1), time.Now()}}},
	}})
	if _, err := (Control{DB: dbBadPol}).Subscriptions(ctx, admin, "t1"); err == nil {
		t.Fatal("expected bad JSON policy error")
	}
	dbBadSeal := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "FROM ep_tenants", rows: [][]driver.Value{{"T1", int64(5), int64(5)}}},
		{match: "SELECT id,credentials FROM ep_targets", rows: [][]driver.Value{{"tg1", "k1:corrupt"}}},
	}})
	if err := (Control{DB: dbBadSeal}).RotateCredentials(ctx, admin, "t1"); err == nil {
		t.Fatal("expected RotateCredentials decrypt error")
	}

	// 5. Projections.RebuildNext with corrupt event payload
	dbProj := openStubDB(t, &stubHandler{steps: []stubStep{
		{match: "FROM ep_replays", rows: [][]driver.Value{{"r1", "t1", time.Now().Add(-time.Hour), time.Now(), int64(10)}}},
		{match: "FROM ep_events", rows: [][]driver.Value{{[]byte("{bad-event")}}},
	}})
	if err := (Projections{DB: dbProj}).RebuildNext(ctx); err == nil {
		t.Fatal("expected RebuildNext corrupt event error")
	}
}
