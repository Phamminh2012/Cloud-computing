# DockSure 🚲

> **A Real-Time Serverless MLOps Pipeline for Urban Bike-Share Dock Forecasting**  
> *100% Cloud-Native, Event-Driven Streaming, and AWS Free-Tier Native ($0.00/month).*

[![AWS Free Tier](https://img.shields.io/badge/AWS_Free_Tier-100%25_Compliant-success?logo=amazon-aws)](docs/technical_spec.md)
[![Architecture](https://img.shields.io/badge/Architecture-Serverless_Event--Driven-blue?logo=serverless)](docs/adr_001_serverless_migration.md)
[![Target City](https://img.shields.io/badge/City-Lyon_(V%C3%A9lo'v)-orange)](https://api.cyclocity.fr/contracts/lyon/gbfs/v3/gbfs.json)

---

## 1. The Problem

In high-density urban bike-share networks (such as **Vélo'v in Lyon** or Vélib' in Paris), cyclists regularly experience the "full dock frustration": you pedal 20 minutes to your destination only to find **zero free docks**, forcing you to search for another station.

**DockSure** solves this by delivering real-time probabilistic forecasts:
$$\mathbb{P}(\text{Available Docks at } t + 20\text{ min} = 0)$$

If a station has a high probability ($\ge 60\%$) of being full, the rider is proactively alerted and guided to the lowest-risk neighboring station.

---

## 2. Serverless Event-Driven Architecture

Instead of heavy 24/7 server clusters, DockSure is built on **100% Serverless cloud primitives** that auto-scale to zero and incur **$0.00 monthly cloud costs**:

```mermaid
flowchart LR
    subgraph Ingestion ["1. Streaming Ingestion"]
        EB["EventBridge (1 min)"] --> Col["Collector Lambda"]
        Col -->|Raw .json.gz| S3Lake[("S3 Data Lake")]
        Col -->|Station Events| SQS["Amazon SQS FIFO"]
    end

    subgraph Inference ["2. Real-Time MLOps"]
        SQS -->|Event Source Mapping| Inf["Inference Lambda (XGBoost)"]
        S3Lake -->|Read model.json| Inf
        Inf -->|Throttled Batch Put| DDB[("DynamoDB (station_latest)")]
    end

    subgraph Serving ["3. Serverless Web UI"]
        DDB --> Api["API Lambda (Function URL)"]
        Api --> Map["Frontend Map (Leaflet.js)"]
    end
```

### Why this architecture?
1. **True Data Streaming:** Amazon SQS FIFO acts as a managed, serverless event stream buffer.
2. **Sub-15ms ML Inference:** A pre-trained XGBoost model evaluates incoming feature vectors directly in Lambda.
3. **FinOps & Zero Cost:** All components run within the permanent **AWS Free Tier** (1M Lambda calls, 1M SQS requests, 25GB DynamoDB, 5GB S3).

---

## 3. Quickstart (Run the PoC Locally)

You can run the full end-to-end pipeline locally **in 10 seconds with zero Docker containers**:

```bash
# 1. Clone & create virtualenv
git clone https://github.com/Phamminh2012/Cloud-computing.git
cd Cloud-computing
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt

# 2. Launch the local end-to-end PoC
python run_poc.py
```

Open **http://localhost:8000** in your browser:
* View all **~466 live Lyon stations** fetched from the GBFS API in real time.
* Color-coded risk levels: 🟢 Low Risk, 🟠 Medium Risk, 🔴 High Risk (Full in 20 min).
* Enter any departure/destination address in Lyon to test the smart OSRM bike routing.

---

## 4. Project Documentation (`docs/`)

The engineering and academic documentation is fully organized in the [`docs/`](docs/) directory:

| Document | Purpose |
|---|---|
| **[docs/technical_spec.md](docs/technical_spec.md)** | **Technical Specifications (Cahier des Charges):** Data models, SQS schemas, DynamoDB design, and API contracts. |
| **[docs/adr_001_serverless_migration.md](docs/adr_001_serverless_migration.md)** | **Architecture Decision Record (ADR):** Detailed trade-off analysis explaining the migration from the legacy Lakehouse cluster to Serverless. |
| **[docs/roadmap.md](docs/roadmap.md)** | **Implementation Roadmap & Work Breakdown:** 5 delivery phases and balanced 3-member role allocation. |
| **[docs/legacy_architecture.md](docs/legacy_architecture.md)** | **Legacy Prototype Documentation:** Complete factual record of the initial Flink/Kafka/Iceberg prototype (v1.0). |

---

## 5. Repository Structure

```text
.
├── docs/                 <- Technical specifications, ADR, and delivery roadmap
├── collector/            <- GBFS ingestion logic (adapted for Collector Lambda)
├── features/             <- Mathematical time-series feature engineering (lags, occupancy)
├── ml/                   <- Offline dataset building, XGBoost training, and MLOps reporting
├── serving/              <- Interactive Leaflet Web GIS (map.html) and Serverless API handler
├── infra/base/           <- Terraform Infrastructure-as-Code (S3, SQS, DynamoDB, Lambdas)
├── run_poc.py            <- Standalone local PoC runner (Zero-Docker, Zero-Cloud)
└── requirements.txt      <- Minimal Python dependencies
```
