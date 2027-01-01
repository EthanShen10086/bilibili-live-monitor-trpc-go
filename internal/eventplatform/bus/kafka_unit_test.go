package bus

import (
	"context"
	"testing"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/domain"
)

func TestOpenValidationAndFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	if _, err := Open(ctx, Config{}); err == nil {
		t.Fatal("expected error for empty brokers and topic")
	}
	if _, err := Open(ctx, Config{Brokers: []string{"127.0.0.1:1"}}); err == nil {
		t.Fatal("expected error for empty topic")
	}
	if _, err := Open(ctx, Config{Brokers: []string{"127.0.0.1:1"}, Topic: "t", Username: "u", Password: "p", TLS: false}); err == nil {
		t.Fatal("expected error for SASL without TLS")
	}
	if _, err := Open(ctx, Config{Brokers: []string{"127.0.0.1:1"}, Topic: "t", Group: "g", TLS: true, Username: "u", Password: "p"}); err == nil {
		t.Fatal("expected ping error for unreachable broker")
	}
}

func TestPublishRejectsInvalidEventBeforeNetwork(t *testing.T) {
	k := &Kafka{Topic: "t"}
	if err := k.Publish(context.Background(), domain.Event{}); err == nil {
		t.Fatal("expected validation error for empty event")
	}
}
