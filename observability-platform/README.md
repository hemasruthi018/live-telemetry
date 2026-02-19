# 🧠 Agentic AIOps & Observability Platform

![Version](https://img.shields.io/badge/version-2.0.0-blue.svg)
![Python](https://img.shields.io/badge/python-3.11-yellow.svg)
![Docker](https://img.shields.io/badge/docker-compose-2496ED.svg)
![Status](https://img.shields.io/badge/status-production_ready-green.svg)

> **From Static Metrics to Semantic Intelligence.**
> An advanced observability stack that uses AI Agents and Dynamic Analytics to eliminate alert fatigue and provide instant root cause analysis.

---

## 📖 Table of Contents
- [Architecture](#-architecture)
- [Key Features](#-key-features)
- [Smart Alerting Logic](#-smart-alerting-logic)
- [Getting Started](#-getting-started)
- [Documentation](#-documentation)
- [Project Structure](#-project-structure)

---

## 🏗️ Architecture

The platform moves beyond simple dashboards by introducing an **Intelligence Layer** (Analytics Engine + database) between the raw telemetry and the user.

```mermaid
graph TD
    subgraph "Infrastructure Layer"
        Order[Order Service] -->|OTLP| OTel[OTel Collector]
        Scale[ScaleApp Services] -->|OTLP| ScaleOTel[Scale Collector]
        OTel & ScaleOTel -->|Scrape| Prom[Prometheus]
    end

    subgraph "AIOps Intelligence Layer"
        Prom -->|Poll 15m| Engine[Analytics Engine]
        Engine -->|Compute| DB[(Analytics DB)]
        Engine -->|Critical| Alert[Alertmanager]
    end

    subgraph "User Interface"
        DB --> Chat[AI Assistant (RAG)]
        Alert --> Email[Email Alerts]
        Prom --> Grafana[Grafana Dashboards]
    end
```

---

## 🌟 Key Features

### 1. 🤖 AI Observability Assistant
*   **Natural Language Interface**: Ask *"What is the status of the Payment Service?"*
*   **RAG Architecture**: The AI (Qwen 2.5) answers using **validated facts** from the Analytics DB, not hallucinations.
*   **Timeline Narration**: "At 10:45, Latency spiked. At 10:50, it stabilized."

### 2. ⚡ "Smart" Dynamic Alerting
Static thresholds (e.g., "Latency > 500ms") fail in complex systems. We implemented **Context-Aware Thresholds**:
*   **ScaleApp Cache** (Redis): Alerts if latency > **100ms** (Performance critical).
*   **ScaleApp Worker** (Batch): Alerts only if latency > **2000ms** (Slow is normal).
*   *Result*: Zero false positives.

### 3. 🛡️ Isolated Dashboards
*   **Strict Service Filtering**: Dashboards strictly filter data by `service_name`, preventing "Order Service" metrics from polluting "ScaleApp" views.
*   **Golden Signals**: Pre-built panels for Latency (P95), Error Rate (%), and Traffic (RPS).

### 4. 📧 Automated Notification Loop
*   **Engine-Driven**: The Analytics Engine pushes alerts to Alertmanager.
*   **Spam Protection**: Alerts are batched (15m interval) and repeated only every 3 hours.

### 5. 🎟️ Automatic JIRA Incident Management
*   **Auto-Creation**: Critical alerts (`Error > 3%` or `Latency > Threshold`) automatically create JIRA tickets.
*   **Deduplication**: Intelligent logic prevents spamming; only *new* incidents trigger tickets. Existing tickets are respected.
*   **Auto-Resolution**: When a service recovers, the ticket is automatically marked as `RESOLVED`.

---

## 🧠 Smart Alerting Logic

| Service Type | Latency Critical | Latency Warning | Rationale |
| :--- | :--- | :--- | :--- |
| **Default API** | > 800ms | > 400ms | Standard web request |
| **Cache (Redis)** | **> 100ms** | **> 20ms** | Caches must be ultra-fast |
| **Worker (Batch)**| **> 2000ms** | **> 1000ms** | Long-running jobs are normal |

---

## 🚀 Getting Started

### Prerequisites
*   Docker & Docker Compose
*   Git

### Installation
1.  **Clone the repository**:
    ```bash
    git clone https://github.com/your-org/aiops-platform.git
    cd aiops-platform
    ```

2.  **Start the Stack**:
    ```bash
    docker-compose up -d --build
    ```
    *Note: This spins up 15+ containers. Ensure you have at least 8GB RAM allocated to Docker.*

3.  **Access Interfaces**:

    | Service | URL | Credentials |
    | :--- | :--- | :--- |
    | **Grafana** | http://localhost:3000 | `admin` / `admin` |
    | **AI Assistant** | http://localhost:8090 | - |
    | **Prometheus** | http://localhost:9090 | - |
    | **Alertmanager** | http://localhost:9093 | - |

---

## 🔌 Integration Guide: Connect Your Cloud Apps

Want to plug your existing AWS/GCP/Azure/On-Prem applications into this AIOps brain? Follow these 4 steps:

### Step 1: Instrument Your App
Add the **OpenTelemetry SDK** to your application code.
*   *Python*: `pip install opentelemetry-distro`
*   *Node.js*: `@opentelemetry/sdk-node`
*   *Java*: `opentelemetry-javaagent.jar`

### Step 2: Point Telemetry to This Platform
Configure your application's exporter to send data to our central OTel Collector.
```bash
export OTEL_EXPORTER_OTLP_ENDPOINT="http://<PLATFORM_IP>:4317"
export OTEL_SERVICE_NAME="my-custom-service"
```

### Step 3: Define Intelligence Rules
Register your service in the **Analytics Engine** (`apps/analytics-engine/main.py`) to give it a "Brain".
Add it to the `THRESHOLDS` dictionary:
```python
"my-custom-service": {
    "latency": (500.0, 200.0), # Critical > 500ms, Warning > 200ms
    "error": (5.0, 1.0)        # Critical > 5%, Warning > 1%
}
```
*The system will now track its health, historical trends, and answer questions like "What happened to my-custom-service?"*

### Step 4: Enable Alerts (Optional)
To get JIRA tickets, simply add your credentials to the `.env` file:
```env
JIRA_EMAIL=...
JIRA_API_TOKEN=...
JIRA_PROJECT_KEY=SCRUM
```

---

## 📚 Documentation


Detailed documentation is available in the `docs/` folder (or root artifacts):

*   📄 **[Project Whitepaper](project_whitepaper.md)**: Executive summary, problem statement, and solution overview. Perfect for presentations.
*   🔧 **[Technical Deep Dive](technical_architecture_deep_dive.md)**: Full system internals, database schema, port mappings, and developer guide.

---

## 📁 Project Structure

```
├── apps/
│   ├── analytics-engine/       # Intelligence Core (Python)
│   ├── ai-assistant/           # RAG Interface (Python/FastAPI)
│   ├── scaleapp-*/             # High-performance microservices
│   └── order/payment/notify    # Standard microservices
├── otel-collector/             # Telemetry Pipeline Config
├── prometheus/                 # Metrics Storage Config
├── alertmanager/               # Alert Routing Config
├── grafana/provisioning/       # Dashboard-as-Code
└── docker-compose.yml          # Orchestration
```

---

## 🔮 Future Roadmap
*   [ ] integration with Slack/PagerDuty.
*   [ ] Anomaly Detection using Isolation Forest (ML).
*   [ ] Kubernetes Helm Charts.

---
