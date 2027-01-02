package eventplatform

import (
	"context"
	"crypto/sha256"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/bus"
	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/domain"
	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/secrets"
	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/store"
)

type fakeKafkaBus struct {
	events    []domain.Event
	consumeFn func(ctx context.Context, handle func(context.Context, domain.Event) error, poison func(context.Context, string) error) error
	closed    bool
}

func (f *fakeKafkaBus) Publish(_ context.Context, e domain.Event) error {
	f.events = append(f.events, e)
	return nil
}

func (f *fakeKafkaBus) Consume(ctx context.Context, handle func(context.Context, domain.Event) error, poison func(context.Context, string) error) error {
	if f.consumeFn != nil {
		return f.consumeFn(ctx, handle, poison)
	}
	<-ctx.Done()
	return nil
}

func (f *fakeKafkaBus) Close() error {
	f.closed = true
	return nil
}

func writeTempWorkerConfig(t *testing.T) string {
	t.Helper()
	apiPort := epFreePort(t)
	adminPort := epFreePort(t)
	for adminPort == apiPort {
		adminPort = epFreePort(t)
	}
	p := filepath.Join(t.TempDir(), "trpc_go.yaml")
	yaml := fmt.Sprintf("global:\n  namespace: Platform\nserver:\n  app: live\n  server: platform\n  max_close_wait_time: 1000\n  admin:\n    ip: 127.0.0.1\n    port: %d\n  service:\n    - name: trpc.live.platform.API\n      ip: 127.0.0.1\n      port: %d\n      network: tcp\n      protocol: http\n      timeout: 2000\nplugins:\n  log:\n    default:\n      - writer: console\n        level: error\n        formatter: json\n", adminPort, apiPort)
	if err := os.WriteFile(p, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestRunAllRolesAndKafkaRole(t *testing.T) {
	origStore := openPlatformStore
	origKafka := openKafkaBus
	t.Cleanup(func() {
		openPlatformStore = origStore
		openKafkaBus = origKafka
	})

	// 1. Store open error
	openPlatformStore = func(context.Context, string, *secrets.Vault) (*store.DB, error) {
		return nil, errors.New("pg down")
	}
	if err := Run(context.Background(), Config{}, "migrate", ""); err == nil {
		t.Fatal("expected store open error")
	}

	// 2. Role migrate
	openPlatformStore = func(context.Context, string, *secrets.Vault) (*store.DB, error) {
		return newEPDB(t, []epStep{
			{match: "pg_advisory_xact_lock"},
			{match: "CREATE TABLE"},
			{match: "COALESCE(max(version)", rows: [][]driver.Value{{int64(0)}}},
			{match: "SELECT checksum", rows: nil},
			{},
			{match: "INSERT INTO ep_migrations"},
			{match: "SELECT checksum", rows: nil},
			{},
			{match: "INSERT INTO ep_migrations"},
		}), nil
	}
	if err := Run(context.Background(), Config{}, "migrate", ""); err != nil {
		t.Fatalf("Run(migrate) failed: %v", err)
	}

	checkSchemaDB := func(t *testing.T) *store.DB {
		t.Helper()
		s1, err := os.ReadFile("store/schema.sql")
		if err != nil {
			t.Fatal(err)
		}
		s2, err := os.ReadFile("store/schema_v2.sql")
		if err != nil {
			t.Fatal(err)
		}
		h1 := fmt.Sprintf("%x", sha256.Sum256(s1))
		h2 := fmt.Sprintf("%x", sha256.Sum256(s2))
		return newEPDB(t, []epStep{
			{match: "SELECT count(*) FROM ep_migrations", rows: [][]driver.Value{{int64(2)}}},
			{match: "SELECT checksum FROM ep_migrations", rows: [][]driver.Value{{h1}}},
			{match: "SELECT checksum FROM ep_migrations", rows: [][]driver.Value{{h2}}},
		})
	}

	// 3. Invalid role via Run & API role (OIDC error path) & Detector with bad RedisURL
	cfgPath := writeTempWorkerConfig(t)
	openPlatformStore = func(context.Context, string, *secrets.Vault) (*store.DB, error) {
		return checkSchemaDB(t), nil
	}
	if err := Run(context.Background(), Config{RetentionDays: 7}, "unknown-role", cfgPath); err == nil {
		t.Fatal("expected error for invalid role")
	}
	if err := Run(context.Background(), Config{RetentionDays: 7, Issuer: "http://127.0.0.1:1/invalid"}, "api", cfgPath); err == nil {
		t.Fatal("expected OIDC error for api role")
	}
	if err := Run(context.Background(), Config{RetentionDays: 7, RedisURL: "://bad-redis"}, "detector", cfgPath); err == nil {
		t.Fatal("expected bad redis url error for detector role")
	}

	// 4. Detector, Sender, Relay roles via Run (cancel quickly)
	for _, role := range []string{"detector", "sender", "relay"} {
		t.Run("role_"+role, func(t *testing.T) {
			openPlatformStore = func(context.Context, string, *secrets.Vault) (*store.DB, error) {
				return checkSchemaDB(t), nil
			}
			openKafkaBus = func(context.Context, bus.Config) (kafkaBus, error) {
				return &fakeKafkaBus{}, nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
			defer cancel()
			_ = Run(ctx, Config{RetentionDays: 7}, role, writeTempWorkerConfig(t))
		})
	}

	// 5. runKafkaRole for router & analytics (consume valid event + poison deadletter)
	for _, role := range []string{"router", "analytics"} {
		t.Run("kafka_"+role, func(t *testing.T) {
			db := newEPDB(t, nil)
			fk := &fakeKafkaBus{
				consumeFn: func(ctx context.Context, handle func(context.Context, domain.Event) error, poison func(context.Context, string) error) error {
					_ = handle(ctx, domain.Event{
						SpecVersion: "1.0",
						ID:          "ev-1",
						Source:      "/bilibili/rooms",
						Type:        "live.started.v1",
						Time:        time.Now(),
						Data:        domain.EventData{SchemaVersion: 1, RequestedRoom: 1616, SessionKey: "k1"},
					})
					_ = poison(ctx, "poison-1")
					return nil
				},
			}
			openKafkaBus = func(context.Context, bus.Config) (kafkaBus, error) { return fk, nil }
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			err := runKafkaRole(ctx, ctx, Config{}, role, store.Control{DB: db}, store.Events{DB: db}, store.Notifications{DB: db}, store.Projections{DB: db})
			if err != nil {
				t.Fatalf("runKafkaRole(%s) failed: %v", role, err)
			}
			if !fk.closed {
				t.Fatalf("expected kafka bus closed for %s", role)
			}
		})
	}
}
