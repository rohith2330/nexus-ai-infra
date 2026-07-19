package main

import (
	"context"
	"encoding/json"
	"log"

	"github.com/redis/go-redis/v9"
	"github.com/sashabaranov/go-openai"
	"github.com/segmentio/kafka-go"
)

// InitKafkaWriter creates the producer for sending tool requests
func InitKafkaWriter(broker, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr:     kafka.TCP(broker),
		Topic:    topic,
		Balancer: &kafka.LeastBytes{},
	}
}

// InitKafkaReader creates the consumer for listening to tool responses
func InitKafkaReader(broker, topic, groupID string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{broker},
		Topic:       topic,
		GroupID:     groupID,
		MinBytes:    10e3,
		MaxBytes:    10e6,
		StartOffset: kafka.FirstOffset,
	})
}

// ConsumeResponses runs in the background, processing tool results and resuming agents
func ConsumeResponses(
	ctx context.Context, 
	breaker *LLMCircuitBreaker,
	rdb *redis.Client, 
	writer *kafka.Writer, 
	stateWriter *kafka.Writer, // <--- ADDED
	modelName string, 
	reader *kafka.Reader,
) {
	for {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			log.Printf("❌ [Kafka] Error reading message: %v", err)
			break
		}

		var resp ToolResponse
		json.Unmarshal(msg.Value, &resp)

		log.Printf("📩 [Kafka] Received tool result for Agent: %s | Tool: %s", resp.AgentID, resp.ToolName)
		
		// --- EVENT SOURCING: Publish the tool completion event ---
		PublishEvent(ctx, stateWriter, resp.AgentID, "tool.completed", map[string]string{
			"tool_name": resp.ToolName,
			"result":    resp.Result,
		})

		// 1. Append tool result to Redis history
		toolResultMsg := openai.ChatCompletionMessage{
			Role:       openai.ChatMessageRoleTool,
			Content:    resp.Result,
			ToolCallID: resp.ToolCallID,
		}
		AddMessageToHistory(ctx, rdb, resp.AgentID, toolResultMsg)

		// 2. Resume the agentic loop (Pass stateWriter here!)
		log.Printf("🔄 [Kafka] Resuming Agent %s...", resp.AgentID)
		ProcessAgentStep(ctx, breaker, rdb, writer, stateWriter, resp.AgentID, resp.RunID, modelName)
	}
}