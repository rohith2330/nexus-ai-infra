package main

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/redis/go-redis/v9"
	"github.com/sashabaranov/go-openai"
	"github.com/segmentio/kafka-go"
)

// HandleRegisterTools accepts JSON schemas from the Python SDK
func HandleRegisterTools(w http.ResponseWriter, r *http.Request) {
	var tools []openai.Tool
	if err := json.NewDecoder(r.Body).Decode(&tools); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	GlobalRegistry.SetTools(tools)
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "tools registered"})
}

// HandleRunAgent initializes an agent and kicks off the loop
func HandleRunAgent(w http.ResponseWriter, r *http.Request, breaker *LLMCircuitBreaker, rdb *redis.Client, writer *kafka.Writer, stateWriter *kafka.Writer, modelName string) {
	var req RunAgentRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// Clear old history and initialize state
	rdb.Del(r.Context(), "agent:"+req.AgentID+":history")
	rdb.HSet(r.Context(), "agent:"+req.AgentID+":state", "status", "THINKING")

	systemMsg := openai.ChatCompletionMessage{
		Role:    openai.ChatMessageRoleSystem,
		Content: "You are a helpful assistant. You have access to specific tools. " +
			"CRITICAL RULE: You must make ONLY ONE tool call at a time. " +
			"Wait for the tool's result to be returned to you before making another tool call or providing a final answer. " +
			"Do not make up answers. Only output valid tool calls using the EXACT argument names specified in the tool definitions.",
	}
	AddMessageToHistory(r.Context(), rdb, req.AgentID, systemMsg)
	
	userMsg := openai.ChatCompletionMessage{Role: openai.ChatMessageRoleUser, Content: req.Prompt}
	AddMessageToHistory(r.Context(), rdb, req.AgentID, userMsg)

	// Publish the start event to the ledger
	PublishEvent(r.Context(), stateWriter, req.AgentID, "agent.started", map[string]string{
		"prompt": req.Prompt,
	})

	// Run the agent loop in the background, passing stateWriter!
	go ProcessAgentStep(context.Background(), breaker, rdb, writer, stateWriter, req.AgentID, "run-1", modelName)

	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]string{"status": "agent started"})
}