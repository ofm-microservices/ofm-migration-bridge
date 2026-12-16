package bridge

import (
	"testing"

	"github.com/ofm-microservices/ofm-common/pkg/migration/events"
	"github.com/segmentio/kafka-go"
)

func TestCanonicalDestinationRoutesRealtimeDeliveryToSharedTopic(t *testing.T) {
	event := events.Envelope{EventType: "realtime.delivery"}
	if got := canonicalDestination("migration", event); got != "realtime" {
		t.Fatalf("realtime destination = %q, want realtime", got)
	}
	event.EventType = "order-service.orders.changed"
	if got := canonicalDestination("migration", event); got != "migration.order-service.orders.changed" {
		t.Fatalf("migration destination = %q", got)
	}
}

func TestDeadLetterMessagePreservesSourceMetadata(t *testing.T) {
	message := kafka.Message{Topic: "cdc.auth.public.auth_credentials", Partition: 3, Offset: 17, Key: []byte("key"), Value: []byte("payload")}

	dlq := deadLetterMessage(message, 10, "schema validation failed")
	if string(dlq.Key) != "key" || string(dlq.Value) != "payload" {
		t.Fatalf("dead letter did not preserve key/value")
	}

	got := make(map[string]string, len(dlq.Headers))
	for _, header := range dlq.Headers {
		got[header.Key] = string(header.Value)
	}
	want := map[string]string{
		"original-topic":     "cdc.auth.public.auth_credentials",
		"original-partition": "3",
		"original-offset":    "17",
		"delivery-count":     "10",
		"dead-letter-reason": "schema validation failed",
	}
	for key, value := range want {
		if got[key] != value {
			t.Errorf("header %q = %q, want %q", key, got[key], value)
		}
	}
}
