package eventplatform

import (
	"context"
	"testing"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/bus"
	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/store"
)

func TestRunAndKafkaRoleErrors(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	// Run fails cleanly on unreachable postgres
	if err := Run(ctx, Config{DSN: "postgres://u:p@127.0.0.1:1/db?connect_timeout=1"}, "detector", ""); err == nil {
		t.Fatal("expected Run error on unreachable DB")
	}
	// runKafkaRole fails cleanly on unreachable kafka for router/analytics/relay
	for _, role := range []string{"relay", "router", "analytics"} {
		c := Config{Kafka: bus.Config{Brokers: []string{"127.0.0.1:1"}, Topic: "t"}}
		if err := runKafkaRole(ctx, ctx, c, role, store.Control{}, store.Events{}, store.Notifications{}, store.Projections{}); err == nil {
			t.Fatalf("expected error for role %s", role)
		}
	}
	// workerListener missing service error
	if _, err := workerListener(ctx, "/nonexistent/trpc.yaml"); err == nil {
		t.Fatal("expected workerListener error")
	}
}
