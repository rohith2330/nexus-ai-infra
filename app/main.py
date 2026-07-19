import os
import sys
import threading
import time

# ==============================================================================
# 1. OPEN TELEMETRY INITIALIZATION (Must be at the very top)
# ==============================================================================
os.environ["OTEL_SERVICE_NAME"] = "nexus-python-app"
os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"] = "http://localhost:4318"
os.environ["OTEL_TRACES_EXPORTER"] = "otlp_proto_http"

from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.requests import RequestsInstrumentor
from opentelemetry.instrumentation.redis import RedisInstrumentor

# Setup Tracer
trace.set_tracer_provider(TracerProvider())
tracer_provider = trace.get_tracer_provider()
tracer_provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))

# Instrument libraries
RequestsInstrumentor().instrument()
RedisInstrumentor().instrument()

print("✅ OpenTelemetry initialized for Python")

# ==============================================================================
# 2. APP LOGIC
# ==============================================================================
# Add parent directory to path so we can import our local packages
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from nexus_sdk import Agent, Tool
from nexus_worker import Worker

# --- DEFINE TOOLS ---

@Tool(description="Gets the current weather for a specific city. You MUST use the 'city' parameter.")
def get_weather(city: str) -> str:
    print(f"  🌍 [App] Executing get_weather for {city}...")
    return f"It is currently 75°F and sunny in {city}."

@Tool(description="Searches the web for a specific query. You MUST use the 'query' parameter.")
def search_web(query: str) -> str:
    print(f"  🔍 [App] Executing search_web for '{query}'...")
    
    if "hike" in query.lower() or "trail" in query.lower():
        return (
            "Search results for hiking in San Francisco: "
            "1. Lands End Trail: Easy, 3.4 miles, stunning ocean views. "
            "2. Twin Peaks: Moderate, 2.8 miles, 360-degree city views. "
            "3. Presidio: Easy, various loops, redwood forests. "
            "Weather today is 75°F and sunny, making it an excellent day for hiking."
        )
    
    return f"Top result for '{query}': No specific information found."

# --- SETUP & RUN ---

def start_worker():
    """Runs the worker in a background thread."""
    worker = Worker()
    worker.register_tool(get_weather)
    worker.register_tool(search_web)
    worker.start()

if __name__ == "__main__":
    # Start the execution engine in the background
    worker_thread = threading.Thread(target=start_worker, daemon=True)
    worker_thread.start()

    # Give the worker a second to initialize
    time.sleep(1)

    # Initialize the Agent (This registers tools with the Go Control Plane)
    my_agent = Agent(tools=[get_weather, search_web])

    # Run the Agent (FRESH ID to ensure clean Redis state)
    my_agent.run(
        agent_id="dev-agent-200", 
        prompt="What is the weather in San Francisco, and can you search the web to see if it's a good day for a hike?"
    )
    
    # Keep the main thread alive so the background worker can finish
    input("\nPress Enter to exit...\n")