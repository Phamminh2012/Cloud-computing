# GBFS Dock Forecast — Technical Architecture & System Documentation

## 1. Executive Summary & Objective

The **GBFS Dock Forecast** system is a real-time data streaming, lakehouse storage, and machine learning pipeline for urban bike-sharing networks (configured by default for **Vélo'v in Lyon, France**). 

The primary problem solved by the platform is answering the rider's question:
> *"If I ride to station X, what is the probability that there will be **zero free docks available in 20 minutes**?"*

The system combines:
1. **Real-time Ingestion:** Continuous polling of open GBFS (General Bikeshare Feed Specification) APIs.
2. **Data Lakehouse:** Medallion architecture (Bronze, Silver, Gold) storing raw JSON and columnar Parquet tables managed by Apache Iceberg.
3. **Stream Processing:** Apache Kafka event bus with Apache Flink for real-time schema validation, deduplication, quarantine, and rolling feature engineering.
4. **Machine Learning (MLOps):** Chronologically trained XGBoost classification models performing real-time inference on streaming feature vectors.
5. **Serverless Serving & Web GIS:** Low-latency NoSQL storage (Amazon DynamoDB), Serverless HTTP endpoints (AWS Lambda Function URLs), and a Leaflet-based interactive routing frontend.

---

## 2. End-to-End System Architecture

```mermaid
flowchart TD
    subgraph S1["1. Ingestion Layer (Bronze)"]
        GBFS["GBFS REST API (Lyon)"] -->|Poll 1/min| Collector["Collector (Lambda / Python)"]
        Collector -->|Compress .json.gz| S3Bronze["S3: bronze/gbfs/..."]
    end

    subgraph S2["2. Decoupling & Replay"]
        S3Bronze -->|Poll new keys| Bridge["Bronze Bridge"]
        Bridge -->|Publish raw events| KafkaRaw["Kafka: gbfs.raw.station-status"]
    end

    subgraph S3["3. Stream Processing (Flink Engine)"]
        KafkaRaw -->|Read & Validate| JobA["Flink Job A: raw_to_silver"]
        JobA -->|Malformed / Invalid| Quarantine["Kafka: station.quarantine"]
        JobA -->|Valid state changes| KafkaSilver["Kafka: station.observations.silver"]

        KafkaSilver -->|Stateful feature math| JobB["Flink Job B: features"]
        JobB -->|Lags, rolling stats, heartbeats| KafkaFeatures["Kafka: station.features.gold"]

        KafkaSilver & KafkaFeatures -->|Commit to tables| JobC["Flink Job C: lakehouse_sinks"]
        JobC --> IcebergTables["Apache Iceberg Tables (S3 / Glue)"]
    end

    subgraph S4["4. Machine Learning & Inference"]
        KafkaFeatures -->|Consume feature batches| Worker["Prediction Worker (Python)"]
        ModelStore["Trained XGBoost (models/production.json)"] -->|Load model| Worker
        Worker -->|Prediction events| KafkaPreds["Kafka: station.predictions"]
        KafkaPreds -->|Job C| IcebergPreds["Iceberg: gold.predictions"]
    end

    subgraph S5["5. Operational Serving & Presentation"]
        Worker -->|Filtered state writes| DynamoDB[("DynamoDB: station_latest")]
        DynamoDB -->|table.scan / get_item| ApiLambda["API (AWS Lambda Function URL)"]
        ApiLambda -->|JSON & HTML| Frontend["Interactive Map (Leaflet.js)"]
    end
```

---

## 3. Detailed Component Breakdown

### 3.1. Ingestion Layer (`collector/collector.py`)
* **Source:** Lyon's GBFS v3 endpoint (`api.cyclocity.fr/contracts/lyon/gbfs/v3/gbfs.json`).
* **Cadence:** `station_status` fetched every 60 seconds; `station_information` fetched hourly.
* **Storage Pattern:** Encapsulates the raw payload inside an envelope containing system metadata (`system_id`, `country`, `timezone`, `ingested_at`, `source_url`), compresses it using Gzip, and writes it directly to S3:
  `bronze/gbfs/<feed>/system_id=<id>/dt=YYYY-MM-DD/hour=HH/<timestamp>.json.gz`
* **Architectural Decoupling:** The collector has no direct dependency on Kafka. If the streaming cluster is halted or under maintenance, raw collection continues without data loss.

### 3.2. Bronze Bridge (`bridge/bridge.py`)
* **Role:** Connects the batch object store (Bronze S3) with the real-time event broker (Kafka).
* **Operation:** Tails S3 for new snapshots since its last bookmark (`bridge/checkpoint/<system_id>.json`).
* **Normalization:** Normalizes GBFS v1, v2, and v3 schemas into a uniform dictionary, preserving raw values without applying domain rejection rules.
* **Kafka Sink:** Publishes individual station records to `gbfs.raw.station-status`, partitioned by `system_id:station_id` to guarantee per-station ordering.

### 3.3. Stream Processing (`flink/jobs/`)
The system runs Apache Flink 1.20 with PyFlink support.

1. **Job A (`job_a_raw_to_silver.sql`):**
   * Reads raw JSON as plain text strings to prevent unhandled deserialization crashes.
   * Performs structural validation (`SCHEMA_*`) and domain checks (`SEMANTIC_*`).
   * Invalid events are routed to `station.quarantine`.
   * Applies deduplication over `(system_id, station_id, event_time_utc)` using Flink windowing (`ROW_NUMBER()`). Only true state changes are forwarded.
   * Serializes valid records into binary **Apache Avro** format registered against Confluent Schema Registry, written to `station.observations.silver`.

2. **Job B (`job_b_features.py`):**
   * Stateful stream feature engineering using Flink's `KeyedProcessFunction` keyed by `station_key`.
   * Calculates features: current available docks/vehicles, historical lags (15, 30, 60 minutes prior), and rolling net changes.
   * Implements **Heartbeat Timers**: Since Silver is change-only, inactive stations would not produce events. Flink event-time timers trigger every 5 minutes to emit fresh features using step-function semantics.
   * Outputs to `station.features.gold`.

3. **Job C (`job_c_lakehouse_sinks.sql`):**
   * Persists Kafka streams into **Apache Iceberg** tables stored in S3/Parquet:
     * `silver.station_observations`
     * `silver.stations`
     * `gold.station_features`
     * `gold.predictions`
   * Locally uses a REST catalog backed by PostgreSQL; uses AWS Glue Data Catalog on cloud deployments.

### 3.4. Machine Learning Pipeline (`ml/`)
* **Data Preparation (`ml/build_dataset.py`):** Generates `gold.training_dataset` by calculating labels:
  $$\text{Label} = 1 \iff \text{Docks available at } (t + 20 \text{ min}) == 0$$
  Stale or non-operational intervals are excluded.
* **Model Training (`ml/train.py`):**
  * Chronological split: 80% train, 10% validation, 10% test (no random shuffling to avoid temporal leakage).
  * Evaluates three model architectures:
    1. *Persistence Baseline:* Assumes station status in 20 min equals current status.
    2. *Logistic Regression:* Standard scaled baseline.
    3. *XGBoost Classifier:* Gradient-boosted decision trees tuned with early stopping on validation log-loss.
  * Writes evaluation metrics (PR-AUC, ROC-AUC, Brier score, calibration curves) to `model_output/`.
  * Automatically promotes candidate model to `models/production.json` only if it outperforms baselines.

### 3.5. Real-Time Inference (`serving/worker.py`)
* Consumes Avro messages from `station.features.gold`.
* Loads the production XGBoost model from S3.
* Evaluates inference batches and publishes predictions to `station.predictions`.
* **Smart Online Store Writer (`OnlineStore`):** Batches updates to DynamoDB `station_latest` table only when:
  * Dock count changes.
  * Predicted probability shifts by $\ge 2\%$.
  * Operational status transitions.
  This throttling drastically minimizes DynamoDB write capacity unit consumption.

### 3.6. Serverless API & Web Client (`serving/`)
* **API Handler (`serving/api.py`):** Single-entrypoint serverless function deployed behind an AWS Lambda Function URL (or local HTTP server):
  * `GET /`: Serves static web frontend.
  * `GET /stations`: Performs a single scan of DynamoDB `station_latest`, joins station geographical coordinates, maps probabilities to categorical risk levels (`LOW`, `MEDIUM`, `HIGH`, `UNAVAILABLE`), and returns JSON.
  * `GET /predictions/{system_id}/{station_id}`: Point-lookup for a specific station.
* **Map Frontend (`serving/map.html`):** Single-page web application using Leaflet.js:
  * Address autocompletion using French national geocoding APIs.
  * Bike route generation using Open Source Routing Machine (OSRM).
  * Color-coded station risk visualization around the rider's destination.

---

## 4. Deployment Environments

### Local Stack (`docker-compose.yml`)
* 11 services: SeaweedFS (S3), Postgres (Catalog DB), Iceberg REST, Kafka, Schema Registry, Flink JobManager, Flink TaskManager, Flink Job Submitter, Collector, Bridge, Prediction Worker, and DynamoDB Local.

### Cloud Deployment (`infra/`)
* **`infra/base/` (Always-on Serverless Base):** S3 bucket, DynamoDB table (`PAY_PER_REQUEST`), Collector Lambda with EventBridge schedules, API Lambda with public Function URL, CloudWatch alarms, and AWS Budget alerts.
* **`infra/session/` (Ephemeral Streaming Cluster):** A single EC2 instance (`t4g.large`, ARM64) running Docker Compose to host Kafka, Flink, and the workers during demo sessions. Configured with a 2-hour auto-termination safety timer.
