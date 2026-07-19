.PHONY: start stop setup replay clean

# Spin up the infrastructure (Kafka, Redis, Jaeger)
setup:
	@echo "🚀 Starting Docker infrastructure..."
	docker-compose up -d
	@echo "⏳ Waiting for Kafka and Redis to be ready..."
	@sleep 5

# Start the Go Control Plane
start-go:
	@echo "🧠 Starting Go Control Plane..."
	cd nexus-control-plane && go run .

# Start the Python App (Worker + SDK)
start-py:
	@echo "⚙️ Starting Python Worker & App..."
	python app/main.py

# Run the Time Machine CLI
replay:
	@echo "⏳ Running Nexus Replay CLI..."
	@read -p "Enter Agent ID to replay: " agent_id; \
	cd nexus-replay && go run main.go $$agent_id

# Stop everything
stop:
	@echo "🛑 Stopping Docker infrastructure..."
	docker-compose down

# Clean up binaries and caches
clean:
	@echo "🧹 Cleaning up..."
	rm -f nexus-control-plane/control-plane
	rm -f nexus-replay/replay
	find . -type d -name "__pycache__" -exec rm -r {} +