package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"github.com/redis/go-redis/v9"
	"github.com/sashabaranov/go-openai"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

// ProcessAgentStep is the core sequential function of the agentic loop
func ProcessAgentStep(
	ctx context.Context, 
	breaker *LLMCircuitBreaker, 
	rdb *redis.Client, 
	writer *kafka.Writer, 
	stateWriter *kafka.Writer, // <-- ADDED
	agentID, runID, modelName string,
) error {
	log.Printf("🧠 [Agent] Processing step for %s...", agentID)
	
	history := GetHistoryFromRedis(ctx, rdb, agentID)
	currentTools := GlobalRegistry.GetTools()

	// DEBUG: Print the tools being sent to the LLM
	toolsJSON, _ := json.MarshalIndent(currentTools, "", "  ")
	log.Printf("🔍 [Agent] Sending tools to LLM:\n%s", string(toolsJSON))

	// Create a new span for this agent step
	tracer := otel.Tracer("nexus-agent")
	ctx, span := tracer.Start(ctx, "ProcessAgentStep")
	span.SetAttributes(attribute.String("agent.id", agentID))
	defer span.End()

	// Call LLM via Circuit Breaker
	_, llmSpan := tracer.Start(ctx, "LLM_API_Call")
	llmSpan.SetAttributes(attribute.String("llm.model", modelName))
	
	resp, err := breaker.CallLLM(ctx, openai.ChatCompletionRequest{
		Model:             modelName,
		Messages:          history,
		Tools:             currentTools,
		ParallelToolCalls: false, 
	})
	
	if err != nil {
		llmSpan.RecordError(err)
		llmSpan.End()
		log.Printf("❌ [Agent] LLM API Error (handled by breaker): %v", err)
		return fmt.Errorf("LLM API error: %w", err)
	}
	llmSpan.End()

	// EXTRACT THE MESSAGE (This fixes the "undefined: msg" error)
	msg := resp.Choices[0].Message
	
	// Publish Event to Ledger
	PublishEvent(ctx, stateWriter, agentID, "llm.responded", map[string]interface{}{
		"content":    msg.Content,
		"tool_calls": msg.ToolCalls,
	})

	AddMessageToHistory(ctx, rdb, agentID, msg)

	// --- SEQUENTIAL TOOL CALL HANDLING ---
	if len(msg.ToolCalls) > 0 {
		toolCall := msg.ToolCalls[0] 
		log.Printf("⚙️ [Agent] LLM requested tool: %s", toolCall.Function.Name)

		var args map[string]interface{}
		json.Unmarshal([]byte(toolCall.Function.Arguments), &args)

		toolReq := ToolRequest{
			AgentID:    agentID,
			RunID:      runID,
			ToolName:   toolCall.Function.Name,
			ToolCallID: toolCall.ID,
			Arguments:  args,
		}

		msgBytes, _ := json.Marshal(toolReq)
		rdb.HSet(ctx, fmt.Sprintf("agent:%s:state", agentID), "status", "WAITING_FOR_TOOL")
		
		writer.WriteMessages(ctx, kafka.Message{Key: []byte(agentID), Value: msgBytes})
		log.Printf("🚀 [Agent] Published to Kafka. Yielding.")
		return nil

	} else {
		log.Printf("🎉 [Agent] FINAL ANSWER: %s", msg.Content)
		rdb.HSet(ctx, fmt.Sprintf("agent:%s:state", agentID), "status", "COMPLETED")
		return nil
	}
}