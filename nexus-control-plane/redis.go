package main

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/redis/go-redis/v9"
	"github.com/sashabaranov/go-openai"
)

// InitRedis creates and tests the Redis connection
func InitRedis(addr string) (*redis.Client, error) {
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		return nil, fmt.Errorf("failed to connect to Redis: %w", err)
	}
	return rdb, nil
}

// AddMessageToHistory appends a chat message to the agent's Redis list
func AddMessageToHistory(ctx context.Context, rdb *redis.Client, agentID string, msg openai.ChatCompletionMessage) {
	msgBytes, _ := json.Marshal(msg)
	key := fmt.Sprintf("agent:%s:history", agentID)
	rdb.RPush(ctx, key, string(msgBytes))
}

// GetHistoryFromRedis fetches the full chronological chat history
func GetHistoryFromRedis(ctx context.Context, rdb *redis.Client, agentID string) []openai.ChatCompletionMessage {
	key := fmt.Sprintf("agent:%s:history", agentID)
	msgStrings, _ := rdb.LRange(ctx, key, 0, -1).Result()
	
	var history []openai.ChatCompletionMessage
	for _, msgStr := range msgStrings {
		var msg openai.ChatCompletionMessage
		json.Unmarshal([]byte(msgStr), &msg)
		history = append(history, msg)
	}
	return history
}