package main

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/sashabaranov/go-openai"
	"github.com/sony/gobreaker"
)

// LLMCircuitBreaker wraps the OpenAI client with fault tolerance
type LLMCircuitBreaker struct {
	cb     *gobreaker.CircuitBreaker
	client *openai.Client
}

// NewLLMCircuitBreaker initializes the breaker with production-ready settings
func NewLLMCircuitBreaker(client *openai.Client) *LLMCircuitBreaker {
	settings := gobreaker.Settings{
		Name:        "LLM_API",
		MaxRequests: 1,               // Allow 1 request in Half-Open state
		Interval:    60 * time.Second, // Reset failure count every 60s
		Timeout:     30 * time.Second, // Time to wait before moving to Half-Open
		ReadyToTrip: func(counts gobreaker.Counts) bool {
			// Trip the circuit if there are 5 consecutive failures
			return counts.ConsecutiveFailures >= 5
		},
		OnStateChange: func(name string, from gobreaker.State, to gobreaker.State) {
			log.Printf("⚡ [CircuitBreaker] State changed from %v to %v", from, to)
		},
	}

	return &LLMCircuitBreaker{
		cb:     gobreaker.NewCircuitBreaker(settings),
		client: client,
	}
}

// CallLLM safely executes the LLM request, handling retries and circuit breaking
func (l *LLMCircuitBreaker) CallLLM(ctx context.Context, req openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
	
	resp, err := l.cb.Execute(func() (interface{}, error) {
		var lastErr error
		maxRetries := 3
		
		for attempt := 0; attempt < maxRetries; attempt++ {
			// go-openai returns a VALUE type, not a pointer
			res, err := l.client.CreateChatCompletion(ctx, req)
			if err == nil {
				// FIX: Return the address (&) so it becomes a pointer
				return &res, nil 
			}
			
			lastErr = err
			log.Printf("⚠️ [CircuitBreaker] LLM attempt %d failed: %v", attempt+1, err)
			
			// If it's a 400 Bad Request (schema error), DO NOT RETRY.
			if isNonRetryableError(err) {
				return nil, err 
			}
			
			// Exponential backoff: 1s, 2s, 4s
			backoff := time.Duration(1<<uint(attempt)) * time.Second
			log.Printf("🔄 [CircuitBreaker] Retrying in %v...", backoff)
			time.Sleep(backoff)
		}
		
		return nil, fmt.Errorf("LLM failed after %d retries: %w", maxRetries, lastErr)
	})

	if err != nil {
		return nil, err
	}

	// Now this cast will succeed because we returned &res
	return resp.(*openai.ChatCompletionResponse), nil
}

// Helper to identify errors that should NOT be retried
func isNonRetryableError(err error) bool {
	errStr := err.Error()
	// 400 Bad Request usually means invalid JSON schema or prompt. Retrying won't fix it.
	if strings.Contains(errStr, "400") || strings.Contains(errStr, "BadRequest") {
		return true
	}
	return false
}