package bus

import (
	"context"
	"testing"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/domain"
)

func TestKafkaOpenAndPublishValidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, err := Open(ctx, Config{}); err == nil {
		t.Fatal("expected missing brokers/topic error")
	}
	if _, err := Open(ctx, Config{Brokers: []string{"127.0.0.1:1"}, Topic: "t", Username: "u", Password: "p", TLS: false}); err == nil {
		t.Fatal("expected SASL requires TLS error")
	}
	if _, err := Open(ctx, Config{Brokers: []string{"127.0.0.1:1"}, Topic: "t", Group: "g", Username: "u", Password: "p", TLS: true}); err == nil {
		t.Fatal("expected unreachable kafka error")
	}
	k := &Kafka{Topic: "t"}
	if err := k.Publish(ctx, domain.Event{}); err == nil {
		t.Fatal("expected invalid event error")
	}
}
