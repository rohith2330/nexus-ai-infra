# 🌌 Nexus: Distributed Event-Sourced Agent Execution Engine

[![Go](https://img.shields.io/badge/Go-1.21+-00ADD8?style=for-the-badge&logo=go&logoColor=white)](https://go.dev/)
[![Python](https://img.shields.io/badge/Python-3.10+-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![Kafka](https://img.shields.io/badge/Apache_Kafka-237C01?style=for-the-badge&logo=apache-kafka&logoColor=white)](https://kafka.apache.org/)
[![Redis](https://img.shields.io/badge/Redis-DC382D?style=for-the-badge&logo=redis&logoColor=white)](https://redis.io/)
[![OpenTelemetry](https://img.shields.io/badge/OpenTelemetry-F8A04B?style=for-the-badge&logo=opentelemetry&logoColor=white)](https://opentelemetry.io/)

**Nexus** is a high-performance, distributed execution engine for Large Language Model (LLM) agents. 

Unlike synchronous frameworks (e.g., LangChain) that block the main thread while waiting for external tool APIs, Nexus decouples the **reasoning layer** from the **execution layer** using an event-driven, microservices architecture. It treats Kafka as the immutable Source of Truth and Redis as a volatile materialized cache.

---

## 🏗️ System Architecture

Nexus utilizes a **Fan-Out / Fan-In** asynchronous architecture. The Go Control Plane yields immediately after requesting a tool, allowing a single instance to manage thousands of concurrent agents without memory exhaustion.

```mermaid
graph TD
    subgraph Developer Experience
        A[Python SDK] -->|@Tool Decorator| B[Auto JSON Schema]
        B -->|HTTP POST /register| C[Go Control Plane]
    end

    subgraph Control Plane (Go)
        C --> D{Agentic Loop Engine}
        D -->|1. Call LLM| E[Circuit Breaker]
        E -->|2. Publish Intent| F[(Kafka: tool.requests)]
        D -->|Update State| G[(Redis: Hot Cache)]
    end

    subgraph Execution Layer (Python)
        F -->|Consume| H[Stateless Worker Pods]
        H -->|3. SETNX Lock + Watchdog| G
        H -->|Execute Tool| I[External APIs / DBs]
        H -->|4. Publish Result| J[(Kafka: tool.responses)]
    end

    subgraph Event Sourcing Ledger
        D -->|Append Event| K[(Kafka: state.transitions)]
        H -->|Append Event| K
        L[nexus-replay CLI] -->|Read from Offset 0| K
    end

    J -->|Consume & Resume Loop| D