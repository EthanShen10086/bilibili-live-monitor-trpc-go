package bus

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/domain"
)

func TestKafkaClosePublishAndCanceledConsume(t *testing.T) {
	cl, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"), kgo.RecordDeliveryTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	k := &Kafka{Client: cl, Topic: "live.events.v1"}
	defer func() { _ = k.Close() }()

	// Publish valid event with canceled context hits json.Marshal + ProduceSync
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	ev := domain.Event{
		SpecVersion: "1.0",
		ID:          "ev-unit-1",
		Source:      "/bilibili/rooms",
		Type:        "live.started.v1",
		Time:        time.Now(),
		Data:        domain.EventData{SchemaVersion: 1, RequestedRoom: 1616, SessionKey: "k1"},
	}
	if err := k.Publish(canceled, ev); err == nil {
		t.Fatal("expected error publishing with canceled ctx")
	}

	// Consume with already-canceled context exits cleanly
	if err := k.Consume(canceled, func(context.Context, domain.Event) error { return nil }, func(context.Context, string) error { return nil }); err != nil {
		t.Fatalf("expected nil on canceled Consume, got %v", err)
	}
}
