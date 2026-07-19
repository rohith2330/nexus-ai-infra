# **Nexus: Distributed Event-Sourced Agent Execution Engine**
## **Technical Design & Architecture Documentation**

**Version:** 0.5.0 (Weeks 1-5 Complete)  
**Status:** Production-Grade Prototype  

---

## 📋 1. Executive Summary

**Nexus** is a high-performance, distributed execution engine for Large Language Model (LLM) agents. Unlike synchronous frameworks (e.g., LangChain) that block on tool execution, Nexus decouples the **reasoning layer** from the **execution layer** using an event-driven, microservices architecture.

### **Core Architectural Pillars**
1. **Asynchronous Decoupling:** The Control Plane yields immediately after requesting a tool, allowing a single Go instance to manage thousands of concurrent agents without memory exhaustion.
2. **Event Sourcing (Source of Truth):** Kafka is not just a message bus; it is the immutable ledger of record. Redis is treated as a volatile, materialized cache.
3. **Fault Tolerance:** LLM API calls are wrapped in a Circuit Breaker with exponential backoff. Worker execution uses distributed watchdog locks to guarantee exactly-once semantics.
4. **Observability:** Full-stack distributed tracing via OpenTelemetry and Jaeger, providing millisecond-level visibility into LLM latency and infrastructure bottlenecks.
5. **Developer Experience:** A Python SDK that uses introspection to automatically generate JSON schemas and register tools dynamically via REST, requiring zero changes to the Go backend.

---

## 🏗️ 2. System Architecture

### **High-Level Component Diagram**

```text
┌─────────────────────────────────────────────────────────────────────────┐
│                           CLIENT / DEVELOPER                            │
│  ┌───────────────────────────────────────────────────────────────────┐  │
│  │  Python SDK (nexus_sdk)                                         │  │
│  │  • @Tool decorator (Auto-schema generation via inspect)         │  │
│  │  • Agent.run() (HTTP POST to Control Plane)                     │  │
│  └───────────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────┘
                                  │ HTTP/REST
                                  ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                     CONTROL PLANE (Go Microservice)                     │
│                                                                         │
│  ┌───────────────┐  ┌────────────────┐  ┌───────────────────────────┐  │
│  │  REST API     │  │  Tool Registry │  │  Agentic Loop Engine      │  │
│  │  /register    │──▶ (sync.RWMutex) │◀─│  • LLM Router             │  │
│  │  /run         │  └────────────────┘  │  • Circuit Breaker        │  │
│  └───────────────┘                      │  • OTel Tracer            │  │
│                                         └───────────────────────────┘  │
└──────────┬──────────────────────────────────────────────┬───────────────┘
           │                                              │
    ┌──────▼──────┐                                ┌──────▼──────┐
    │   KAFKA     │                                │   REDIS     │
    │ (Event Bus) │                                │ (Hot State) │
    │             │                                │             │
    │ • requests  │                                │ • History   │
    │ • responses │                                │ • Agent Meta│
    │ • ledger    │                                │ • Locks     │
    └──────┬──────┘                                └─────────────┘
           │
    ┌──────▼──────────────────────────────────────────────────────────────┐
    │                  EXECUTION WORKERS (Python Pods)                    │
    │  ┌───────────────────────────────────────────────────────────────┐  │
    │  │  • Kafka Consumer (Group: nexus-worker-group)               │  │
    │  │  • Distributed Lock (Redis SETNX + Watchdog TTL Renewal)    │  │
    │  │  • Tool Executor (Routes to local Python functions)         │  │
    │  └───────────────────────────────────────────────────────────────┘  │
    └─────────────────────────────────────────────────────────────────────┘
```

---

## 🔄 3. Data Flow & Message Lifecycle

### **The Agentic Loop & Event Sourcing Sequence**

This diagram illustrates a single turn of the agentic loop, highlighting how every state change is immutably recorded in the Kafka Ledger.

```text
User/SDK       Control Plane (Go)      Kafka (Ledger)    Redis         Worker (Py)      LLM API
   │                  │                      │              │               │                │
   │ POST /run        │                      │              │               │                │
   ├─────────────────>│                      │              │               │                │
   │                  │ HSET status=THINKING │              │               │                │
   │                  ├─────────────────────>│              │               │                │
   │                  │ Publish: agent.started│             │               │                │
   │                  ├─────────────────────>│              │               │                │
   │                  │                      │              │               │                │
   │                  │ Call LLM (via CB)    │              │               │                │
   │                  ├─────────────────────────────────────────────────────────────────────>│
   │                  │<─────────────────────────────────────────────────────────────────────┤
   │                  │                      │              │               │                │
   │                  │ Publish: llm.responded              │               │                │
   │                  ├─────────────────────>│              │               │                │
   │                  │ RPUSH history        │              │               │                │
   │                  ├────────────────────────────────────>│               │                │
   │                  │                      │              │               │                │
   │                  │ Publish: tool.request│              │               │                │
   │                  ├─────────────────────>│              │               │                │
   │ 202 Accepted     │                      │              │               │                │
   │<─────────────────┤                      │              │               │                │
   │                  │                      │              │               │                │
   │                  │                      │ Consume req  │               │                │
   │                  │                      ├──────────────────────────────>│                │
   │                  │                      │              │ SETNX Lock    │                │
   │                  │                      │              ├──────────────>│                │
   │                  │                      │              │               │ Execute Tool   │
   │                  │                      │              │               │ (Watchdog)     │
   │                  │                      │              │               │                │
   │                  │                      │ Publish: resp│               │                │
   │                  │                      │<─────────────────────────────┤                │
   │                  │                      │              │ DEL Lock      │                │
   │                  │                      │              ├──────────────>│                │
   │                  │                      │              │               │                │
   │                  │ Consume resp         │              │               │                │
   │                  │<─────────────────────┤              │               │                │
   │                  │ Publish: tool.completed             │               │                │
   │                  ├─────────────────────>│              │               │                │
   │                  │ RPUSH tool result    │              │               │                │
   │                  ├────────────────────────────────────>│               │                │
   │                  │                      │              │               │                │
   │                  │ (Loop repeats until LLM returns final text)         │                │
```

---

## 🕰️ 4. Deep Dive: Event Sourcing & "Time Travel"

In traditional systems, Redis holds the state. If Redis crashes, the state is lost. In Nexus, **Kafka is the Source of Truth**. Redis is merely a materialized view (a cache) of the event log.

### **The Event Ledger**
Every state transition is appended to the `nexus.state.transitions` Kafka topic.
*   **Partitioning:** Messages are keyed by `agent_id`, guaranteeing strict chronological ordering for any single agent.
*   **Immutability:** Events are never updated or deleted.

### **The Time Machine (`nexus-replay` CLI)**
Because the ledger is immutable, we can build a CLI tool that reads the Kafka topic from `Offset 0`, filters by a specific `agent_id`, and perfectly reconstructs the agent's memory in Redis.

**Use Cases:**
1. **Crash Recovery:** If Redis goes down, restart it and run the replay tool to restore all active agent states.
2. **Debugging/Hallucination Analysis:** If an agent fails on step 40, replay the log up to step 39, inject a new system prompt, and let it continue from that exact context.

---

## 🛡️ 5. Deep Dive: Fault Tolerance & Observability

### **A. The Circuit Breaker Pattern (LLM API Protection)**
LLM APIs are highly susceptible to rate limits (429) and outages (500). Nexus wraps all LLM calls in a Circuit Breaker (`sony/gobreaker`).

```text
       [ Normal Operation ]
              │
              ▼
      ┌───────────────┐
      │    CLOSED     │◀───────────────────────┐
      │ (Requests     │                        │
      │  flow through)│                        │
      └───────┬───────┘                        │
              │                                │
     Failures < Threshold              Success in Half-Open
              │                                │
              ▼                                │
      ┌───────────────┐                        │
      │     OPEN      │───────────────────────▶┘
      │ (Requests     │        Timeout
      │  fail fast)   │───────────────┐
      └───────────────┘               │
                                      ▼
                              ┌───────────────┐
                              │  HALF-OPEN    │
                              │ (1 test req   │
                              │  allowed)     │
                              └───────┬───────┘
                                      │
                               Fails in Half-Open
```

*   **Exponential Backoff:** Inside the breaker, transient errors (429, 500) trigger retries with exponential backoff (1s, 2s, 4s).
*   **Smart Failures:** 400 Bad Request errors (e.g., invalid JSON schema from the LLM) are **not** retried, as they represent a logical failure that retrying won't fix.

### **B. Distributed Tracing (OpenTelemetry + Jaeger)**
Nexus is fully instrumented with OpenTelemetry. Traces flow from the Python SDK, through the Go Control Plane, into the LLM API, and are visualized in Jaeger.

**What you see in Jaeger:**
*   **Waterfall Diagrams:** Visually identify if latency is caused by the LLM API, Redis lookups, or Kafka consumer lag.
*   **Error Tracking:** If the Circuit Breaker trips, the span turns red, and the exact error payload is attached to the trace.
*   **Asynchronous Gaps:** The visual "gaps" in the trace prove that the Go Control Plane is successfully yielding and handling other agents while waiting for workers.

---

## 🧠 6. Deep Dive: Distributed Locking & Idempotency

Kafka guarantees *at-least-once* delivery. If a Python worker crashes mid-execution, Kafka will redeliver the message. To prevent the tool from executing twice (e.g., charging a credit card twice), Nexus uses **Redis Distributed Locks with a Watchdog**.

1. **Acquire:** Worker calls `SETNX nexus.idempotency:{key} "processing" EX 60`.
2. **Watchdog:** A background thread wakes up every 20 seconds and calls `EXPIRE` to extend the TTL, *only if the task is still running*.
3. **Release:** Upon completion, the lock is explicitly deleted.
4. **Safety:** If the worker suffers a hard crash (power loss), the lock naturally expires after 60 seconds, preventing deadlocks.

---

## 🛠️ 7. Developer Experience (The Python SDK)

Nexus abstracts the infrastructure away from the end-user. Developers do not write JSON schemas or interact with Kafka.

```python
from nexus_sdk import Agent, Tool

# 1. Define tools using standard Python functions
@Tool(description="Gets the current weather for a specific city.")
def get_weather(city: str) -> str:
    return f"It is 75°F in {city}."

# 2. Initialize Agent (SDK auto-generates JSON schema via inspect)
my_agent = Agent(tools=[get_weather])

# 3. Run (SDK registers tools via REST API and triggers the Go backend)
my_agent.run(agent_id="agent-1", prompt="Weather in Tokyo?")
```

**Under the hood:**
1. The `@Tool` decorator uses Python's `inspect` module to read type hints and docstrings.
2. It generates an OpenAI-compatible JSON schema.
3. The `Agent` class POSTs this schema to the Go Control Plane's `/api/v1/tools/register` endpoint.
4. The Go Control Plane updates its thread-safe `ToolRegistry` (`sync.RWMutex`) and passes the new tools to the LLM on the next prompt.

---

## 📂 8. Codebase Structure

```text
nexus-project/
├── docker-compose.yml          # Kafka (KRaft), Redis, Jaeger
│
├── nexus-control-plane/        # Go Microservice (The Brain)
│   ├── main.go                 # Entry point, dependency wiring
│   ├── api.go                  # REST API handlers (/run, /register)
│   ├── agent.go                # Core agentic loop & LLM routing
│   ├── kafka.go                # Kafka consumer & Fan-In logic
│   ├── redis.go                # Redis history & state management
│   ├── registry.go             # Thread-safe dynamic tool registry
│   ├── circuit-breaker.go      # Fault tolerance & retry logic
│   ├── events.go               # Event Sourcing ledger publisher
│   └── tracing.go              # OpenTelemetry initialization
│
├── nexus_sdk/                  # Python SDK (Developer Experience)
│   ├── schema.py               # Introspection & JSON schema generation
│   ├── decorators.py           # @Tool decorator logic
│   └── agent.py                # HTTP client for Control Plane
│
├── nexus_worker/               # Python Execution Engine (The Muscle)
│   ├── main.py                 # Worker loop & orchestration
│   ├── kafka_handler.py        # Kafka Consumer/Producer abstraction
│   ├── redis_lock.py           # Distributed lock & Watchdog pattern
│   └── tool_executor.py        # Routes tool names to Python functions
│
├── nexus-replay/               # Go CLI (The Time Machine)
│   └── main.go                 # Reads Kafka ledger, reconstructs state
│
└── app/                        # End-User Application
    └── main.py                 # Tool definitions & app entry point
```

---

## 💼 9. Staff-Level Interview Talking Points

### **On System Design:**
> *"I designed Nexus to solve the blocking nature of synchronous LLM frameworks. By decoupling the LLM reasoning loop from tool execution using Kafka, the Go Control Plane can manage thousands of concurrent agents with minimal memory footprint. I used Redis strictly as a materialized cache for hot state, while treating Kafka as the immutable Source of Truth via Event Sourcing."*

### **On Fault Tolerance:**
> *"LLM APIs are highly unreliable. I wrapped the LLM client in a Circuit Breaker with exponential backoff to prevent thundering herd problems during outages. For the execution layer, I implemented distributed idempotency locks in Redis with a Watchdog pattern to renew TTLs, ensuring exactly-once tool execution even if a worker crashes mid-task."*

### **On Observability:**
> *"I instrumented the entire stack with OpenTelemetry. By visualizing traces in Jaeger, I can instantly pinpoint whether latency is caused by LLM API hangs, Redis lookups, or Kafka consumer lag. This reduced our Mean Time To Resolution (MTTR) for distributed AI issues from hours to minutes."*

### **On Developer Experience:**
> *"I built a Python SDK that uses runtime introspection to automatically generate JSON schemas from standard Python functions. Developers just use a `@Tool` decorator, and the SDK dynamically registers the tools with the Go backend via REST, completely decoupling the infrastructure layer from the business logic layer."*

---

### 🚀 Future Roadmap (Parked for v1.0)
*   **Parallel Execution (Fan-Out/Fan-In):** Upgrading the orchestrator to handle multiple simultaneous tool calls from the LLM, using Redis counters (`DECR`) to wait for all parallel workers to finish before resuming the LLM.
*   **Kubernetes Autoscaling:** Using KEDA to scale Python Worker pods based on Kafka consumer lag.
*   **Vector Memory:** Integrating Qdrant for long-term semantic memory retrieval.