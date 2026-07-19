package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/sashabaranov/go-openai"
	"github.com/segmentio/kafka-go"
)

// Event matches the structure published by the Control Plane
type Event struct {
	AgentID   string          `json:"agent_id"`
	Timestamp int64           `json:"timestamp"`
	EventType string          `json:"event_type"`
	Payload   json.RawMessage `json:"payload"`
}

func main() {
	if len(os.Args) < 2 {
		log.Fatal("Usage: ./replay <agent_id>")
	}
	targetAgentID := os.Args[1]

	ctx := context.Background()
	
	// We use a unique GroupID so this CLI doesn't interfere with the Control Plane's offsets
	uniqueGroupID := fmt.Sprintf("nexus-replay-cli-%d", time.Now().UnixNano())

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{"localhost:9092"},
		Topic:       "nexus.state.transitions",
		GroupID:     uniqueGroupID, 
		StartOffset: kafka.FirstOffset, // Start from the beginning of time!
	})
	defer reader.Close()

	fmt.Printf("⏳ Replaying immutable ledger for Agent: %s...\n\n", targetAgentID)

	var history []openai.ChatCompletionMessage
	eventCount := 0

	for {
		// FIX: Create a context with a 2-second timeout for THIS specific read attempt
		ctxTimeout, cancel := context.WithTimeout(ctx, 2*time.Second)
		
		msg, err := reader.ReadMessage(ctxTimeout)
		cancel() // Always cancel to release resources

		if err != nil {
			// If the context times out, it means no new messages arrived for 2 seconds.
			// We assume we've reached the end of the current historical log.
			if err == context.DeadlineExceeded {
				fmt.Println("\n⏳ Reached end of current ledger (no new messages for 2s).")
				break
			}
			log.Printf("Error reading message: %v", err)
			break
		}

		var event Event
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			continue
		}

		// Filter: Only process events for our target agent
		if event.AgentID == targetAgentID {
			eventCount++
			processEvent(event, &history)
		}
	}

	if eventCount == 0 {
		fmt.Printf("⚠️  No events found for agent '%s' in the ledger.\n", targetAgentID)
		return
	}

	fmt.Printf("\n✅ Replay complete. Processed %d events.\n", eventCount)
	fmt.Println("=========================================================")
	fmt.Println("📜 RECONSTRUCTED CONTEXT WINDOW (Ready for LLM):")
	fmt.Println("=========================================================")
	for i, msg := range history {
		fmt.Printf("[%d] Role: %s\n", i, msg.Role)
		if msg.Content != "" {
			fmt.Printf("    Content: %s\n", msg.Content)
		}
		if len(msg.ToolCalls) > 0 {
			fmt.Printf("    Tool Calls: %v\n", msg.ToolCalls)
		}
		if msg.ToolCallID != "" {
			fmt.Printf("    Tool Call ID: %s\n", msg.ToolCallID)
		}
	}
}

func processEvent(event Event, history *[]openai.ChatCompletionMessage) {
	// Format timestamp to HH:MM:SS
	t := time.UnixMilli(event.Timestamp).Format("15:04:05")

	switch event.EventType {
	case "agent.started":
		var payload map[string]string
		json.Unmarshal(event.Payload, &payload)
		
		fmt.Printf("🟢 [%s] AGENT STARTED\n", t)
		fmt.Printf("   Prompt: %s\n", payload["prompt"])
		
		// Reconstruct initial context
		*history = append(*history, openai.ChatCompletionMessage{
			Role:    "system", 
			Content: "You are a helpful assistant. You have access to specific tools.",
		})
		*history = append(*history, openai.ChatCompletionMessage{
			Role:    "user", 
			Content: payload["prompt"],
		})

	case "llm.responded":
		var payload struct {
			Content   string            `json:"content"`
			ToolCalls []openai.ToolCall `json:"tool_calls"`
		}
		json.Unmarshal(event.Payload, &payload)
		
		fmt.Printf("🤖 [%s] LLM RESPONDED\n", t)
		if payload.Content != "" {
			fmt.Printf("   Content: %s\n", payload.Content)
		}
		if len(payload.ToolCalls) > 0 {
			for _, tc := range payload.ToolCalls {
				fmt.Printf("   🛠️  Requested Tool: %s(%s)\n", tc.Function.Name, tc.Function.Arguments)
			}
		}

		// Reconstruct assistant message
		*history = append(*history, openai.ChatCompletionMessage{
			Role:      "assistant",
			Content:   payload.Content,
			ToolCalls: payload.ToolCalls,
		})

	case "tool.completed":
		var payload map[string]string
		json.Unmarshal(event.Payload, &payload)
		
		fmt.Printf("🔧 [%s] TOOL COMPLETED\n", t)
		fmt.Printf("   Tool: %s\n", payload["tool_name"])
		fmt.Printf("   Result: %s\n", payload["result"])

		// Reconstruct tool message
		*history = append(*history, openai.ChatCompletionMessage{
			Role:    "tool",
			Content: payload["result"],
		})
	}
	fmt.Println("---------------------------------------------------------")
}