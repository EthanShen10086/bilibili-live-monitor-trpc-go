package bus

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/domain"
	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/monitor"
)

// TestIntegrationEnvKafkaPublishConsume runs only when TEST_KAFKA_BROKERS
// (or EVENT_TEST_KAFKA) names a disposable broker. It publishes one event and
// consumes it end-to-end through a real consumer group.
func TestIntegrationEnvKafkaPublishConsume(t *testing.T) {
	brokers := os.Getenv("TEST_KAFKA_BROKERS")
	if brokers == "" {
		brokers = os.Getenv("EVENT_TEST_KAFKA")
	}
	if brokers == "" {
		t.Skip("TEST_KAFKA_BROKERS not set; skipping real Kafka integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	topic := "live.events.v1"
	producer, err := Open(ctx, Config{Brokers: strings.Split(brokers, ","), Topic: topic})
	if err != nil {
		t.Fatalf("open producer: %v", err)
	}
	defer producer.Close()

	id := "env-" + monitor.ID()
	ev := domain.Event{SpecVersion: "1.0", ID: id, Source: "/bilibili/rooms", Type: "live.started.v1", Time: time.Now().UTC(), Data: domain.EventData{SchemaVersion: 1, RequestedRoom: 1616, SessionKey: id}}
	if err := producer.Publish(ctx, ev); err != nil {
		t.Fatalf("publish: %v", err)
	}

	consumer, err := Open(ctx, Config{Brokers: strings.Split(brokers, ","), Topic: topic, Group: "env-integration-" + monitor.ID()})
	if err != nil {
		t.Fatalf("open consumer: %v", err)
	}
	defer consumer.Close()

	got := make(chan domain.Event, 1)
	var once sync.Once
	done := make(chan error, 1)
	child, stop := context.WithCancel(ctx)
	defer stop()
	go func() {
		done <- consumer.Consume(child, func(_ context.Context, e domain.Event) error {
			if e.ID == id {
				once.Do(func() { got <- e })
			}
			return nil
		}, func(context.Context, string) error { return nil })
	}()
	select {
	case e := <-got:
		if e.Data.SessionKey != id || e.Type != "live.started.v1" {
			t.Fatalf("unexpected event: %+v", e)
		}
	case <-ctx.Done():
		t.Fatal("published event was not consumed")
	}
	stop()
	<-done
}
