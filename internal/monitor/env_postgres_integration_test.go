package monitor

import (
	"context"
	"os"
	"testing"
	"time"
)

// TestIntegrationEnvPostgresCRUDAndIdempotency runs only when TEST_POSTGRES_DSN
// (or MONITOR_TEST_POSTGRES) points at a disposable PostgreSQL database.
// Local "go test ./..." skips it so developer machines stay dependency-free.
func TestIntegrationEnvPostgresCRUDAndIdempotency(t *testing.T) {
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		dsn = os.Getenv("MONITOR_TEST_POSTGRES")
	}
	if dsn == "" {
		t.Skip("TEST_POSTGRES_DSN not set; skipping real PostgreSQL integration test")
	}
	c := testConfig(t)
	c.Deployment.Active = "cloud"
	c.Platform.Storage = "postgres"
	c.Platform.SubscriptionID = "env-" + ID()
	c.Platform.Postgres.DSNEnv = "TEST_ENV_PLATFORM_PG"
	t.Setenv("TEST_ENV_PLATFORM_PG", dsn)

	s, err := OpenPostgres(context.Background(), c)
	if err != nil {
		t.Fatalf("open postgres: %v", err)
	}
	t.Cleanup(func() {
		_, _ = s.DB.Exec("DELETE FROM lm_jobs WHERE scope=$1", s.Scope)
		_, _ = s.DB.Exec("DELETE FROM lm_observations WHERE scope=$1", s.Scope)
		_, _ = s.DB.Exec("DELETE FROM lm_scopes WHERE scope=$1", s.Scope)
		_ = s.Close()
	})

	if ok, err := s.Leadership(); err != nil || !ok {
		t.Fatalf("leadership: ok=%v err=%v", ok, err)
	}
	now := time.Now()
	obs := Observation{RoomID: c.Subscription.RoomID, Live: true, Start: "integration-session", At: now.UnixMilli(), Title: "integration"}
	added, err := s.Observe(obs, true, 30)
	if err != nil || !added {
		t.Fatalf("first observe should enqueue one job: added=%v err=%v", added, err)
	}
	added, err = s.Observe(obs, true, 30)
	if err != nil || added {
		t.Fatalf("duplicate observe must be idempotent: added=%v err=%v", added, err)
	}
	job, err := s.Due(now.Add(time.Second))
	if err != nil || job == nil {
		t.Fatalf("due job missing: %v %v", job, err)
	}
	if err := s.Sent(job.Key); err != nil {
		t.Fatalf("mark sent: %v", err)
	}
	sent, err := s.IsSent(job.Key)
	if err != nil || !sent {
		t.Fatalf("IsSent after Sent: %v %v", sent, err)
	}
	again, err := s.Due(now.Add(time.Second))
	if err != nil || again != nil {
		t.Fatalf("sent job must not be claimed again: %v %v", again, err)
	}
	counts, err := s.Counts()
	if err != nil || counts["sent"] != 1 {
		t.Fatalf("counts: %v %v", counts, err)
	}
	phase, err := s.PollingPhase(obs.RoomID)
	if err != nil || phase != "notified_live" {
		t.Fatalf("phase: %q %v", phase, err)
	}
	reopened, err := OpenPostgres(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if sent, err := reopened.IsSent(job.Key); err != nil || !sent {
		t.Fatalf("sent state lost after reopen: %v %v", sent, err)
	}
}
