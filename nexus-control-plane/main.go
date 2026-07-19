package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/sashabaranov/go-openai"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 0. Initialize OpenTelemetry
	shutdown := InitTracer(ctx)
	defer shutdown()

	// Handle graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// 1. Initialize Redis
	rdb, err := InitRedis("localhost:6379")
	if err != nil {
		log.Fatalf("Redis Error: %v", err)
	}
	log.Println("✅ Connected to Redis")

	// 2. Initialize LLM Client (Provider Agnostic)
	apiKey := os.Getenv("LLM_API_KEY")
	if apiKey == "" { log.Fatal("LLM_API_KEY environment variable not set") }

	config := openai.DefaultConfig(apiKey)
	config.BaseURL = "https://api.groq.com/openai/v1" // Change to OpenRouter/Ollama if needed
	modelName := "llama-3.1-8b-instant"
	
	client := openai.NewClientWithConfig(config)
	log.Printf("✅ Connected to LLM Provider: %s (Model: %s)", config.BaseURL, modelName)

		// Initialize Circuit Breaker
	llmBreaker := NewLLMCircuitBreaker(client)
	log.Println("✅ Circuit Breaker initialized for LLM API")

	// 1. Define the broker string FIRST
	kafkaBroker := "localhost:29092"

	// 2. Initialize State Event Writer (now kafkaBroker is defined)
	stateWriter := InitStateWriter(kafkaBroker)
	defer stateWriter.Close()

	// 3. Initialize Kafka Tool Request Writer
	writer := InitKafkaWriter(kafkaBroker, "nexus.tool.requests")
	defer writer.Close()

	// 4. Initialize Kafka Tool Response Reader
	reader := InitKafkaReader(kafkaBroker, "nexus.tool.responses", "nexus-control-plane-group")
	defer reader.Close()

	// 5. Start Background Consumer (Pass the stateWriter!)
	go ConsumeResponses(ctx, llmBreaker, rdb, writer, stateWriter, modelName, reader)

	// 6. Setup HTTP API Routes
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/tools/register", HandleRegisterTools)
	mux.HandleFunc("/api/v1/agent/run", func(w http.ResponseWriter, r *http.Request) {
		// Pass stateWriter here!
		HandleRunAgent(w, r, llmBreaker, rdb, writer, stateWriter, modelName)
	})
	
	log.Println("🌐 [API] Starting HTTP server on :8081")
	go http.ListenAndServe(":8081", mux)

	// Keep main thread alive until shutdown signal
	<-sigChan
	log.Println("🛑 Shutting down Nexus Control Plane...")
	cancel()
}