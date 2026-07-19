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
    subgraph Developer_Experience["Developer Experience"]
        A[Python SDK] --> B[Auto JSON Schema]
        B --> C[Go Control Plane]
    end

    subgraph Control_Plane["Control Plane (Go)"]
        C --> D{Agentic Loop Engine}
        D --> E[Circuit Breaker]
        E --> F[(Kafka tool.requests)]
        D --> G[(Redis Hot Cache)]
    end

    subgraph Execution_Layer["Execution Layer (Python)"]
        F --> H[Stateless Worker Pods]
        H --> I[SETNX Lock + Watchdog]
        I --> G
        H --> J[External APIs / DBs]
        H --> K[(Kafka tool.responses)]
    end

    subgraph Event_Sourcing["Event Sourcing Ledger"]
        D --> L[(Kafka state.transitions)]
        H --> L
        M[nexus-replay CLI] --> L
    end

    K --> D