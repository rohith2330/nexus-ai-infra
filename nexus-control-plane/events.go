package main

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

// Event represents an immutable state transition
type Event struct {
	AgentID   string      `json:"agent_id"`
	Timestamp int64       `json:"timestamp"`
	EventType string      `json:"event_type"`
	Payload   interface{} `json:"payload"`
}

// InitStateWriter creates the Kafka producer for the event ledger
func InitStateWriter(broker string) *kafka.Writer {
	return &kafka.Writer{
		Addr:     kafka.TCP(broker),
		Topic:    "nexus.state.transitions",
		Balancer: &kafka.LeastBytes{},
	}
}

// PublishEvent writes an immutable event to the ledger
func PublishEvent(ctx context.Context, writer *kafka.Writer, agentID, eventType string, payload interface{}) {
	event := Event{
		AgentID:   agentID,
		Timestamp: time.Now().UnixMilli(),
		EventType: eventType,
		Payload:   payload,
	}

	msgBytes, err := json.Marshal(event)
	if err != nil {
		log.Printf("❌ [Events] Failed to marshal event: %v", err)
		return
	}

	err = writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(agentID), // CRITICAL: Ensures all events for this agent go to the same partition
		Value: msgBytes,
	})
	if err != nil {
		log.Printf("❌ [Events] Failed to publish event: %v", err)
	} else {
		log.Printf(" [Events] Published event: %s for %s", eventType, agentID)
	}
}
