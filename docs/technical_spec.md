# TECHNICAL SPECIFICATION (Cahier des Charges)

**Project Codename:** **DockSure**  
**Full Academic Title:** *DockSure: A Real-Time Serverless MLOps Pipeline for Urban Bike-Share Dock Forecasting*  
**Architecture Paradigm:** 100% Serverless, Event-Driven Streaming & MLOps Pipeline (AWS Free-Tier Native)  
**Initial Deployment:** Lyon (Vélo'v GBFS v3), Multi-City Configurable  

---

## 1. Executive Summary & Problem Statement

Urban bike-share networks face severe supply-demand imbalances during peak commuting hours. Cyclists regularly arrive at their destination station only to discover **zero available docks**, forcing unplanned detours.

**DockSure** delivers real-time probabilistic forecasts:
$$\mathbb{P}(\text{Available Docks at } t + 20\text{ min} = 0)$$

The system is designed to fulfill all three core requirements of the Cloud Computing curriculum:
1. **Data Streaming:** High-throughput, event-driven streaming ingestion and micro-batch stream processing.
2. **MLOps:** Automated feature extraction, offline chronological model training, versioned model registry, and real-time inference.
3. **Serverless Computing:** 100% cloud-native serverless architecture with zero persistent servers, auto-scaling to zero, and strictly **$0.00 monthly cloud cost**.

---

## 2. Target Architecture (Serverless Event-Driven)

```mermaid
flowchart TD
    subgraph Ingestion ["1. Event Ingestion & Data Lake"]
        GBFS["External GBFS API (Lyon / Multi-City)"] -->|Trigger every 1 min| ColLambda["Collector Lambda (Python 3.12)"]
        ColLambda -->|Archive Raw Snapshot .json.gz| S3Lake[("Amazon S3 Data Lake (raw/)")]
        ColLambda -->|Fan-out Station Events| SQS["Amazon SQS FIFO (Event Streaming Buffer)"]
    end

    subgraph Processing ["2. Streaming Inference & MLOps"]
        SQS -->|Event Source Mapping (Batch = 50)| InfLambda["Inference Lambda (Python + XGBoost)"]
        S3Models[("S3 Model Registry (production.json)")] -->|Load Booster at Cold Start| InfLambda
        InfLambda -->|Feature Calculation & Vectorization| InfLambda
        InfLambda -->|Batch Put (State-Change Throttled)| DDB[("DynamoDB: station_latest")]
    end

    subgraph Serving ["3. Serverless API & Interactive Web GIS"]
        DDB -->|Single Scan / Point Read| ApiLambda["API Lambda (Python 3.12)"]
        ApiLambda -->|Lambda Function URL (HTTPS)| WebClient["Web Client (Leaflet.js + OSRM Routing)"]
    end
```

---

## 3. Technology Stack & AWS Free Tier Budget

Every single chosen service falls within the permanent **AWS Free Tier (Always Free)**:

| Layer | Service | Role in DockSure | AWS Free Tier Allowance | Our Monthly Usage | Cost |
|---|---|---|---|---|---|
| **Scheduling** | Amazon EventBridge | Triggers collector every 60s | 14,000,000 invocations / mo | 43,200 invocations | **$0.00** |
| **Ingestion** | AWS Lambda | Pulls GBFS, writes S3 & SQS | 1,000,000 requests + 3.2M s | ~86,400 invocations | **$0.00** |
| **Data Lake** | Amazon S3 | Stores raw historical JSON files | 5 GB standard storage | ~1.2 GB / year (compressed) | **$0.00** |
| **Streaming** | Amazon SQS (FIFO) | Decoupled event streaming queue | 1,000,000 requests / mo | ~45,000 batch messages | **$0.00** |
| **ML Inference** | AWS Lambda | Computes features & XGBoost probabilities | Part of 1M requests Free Tier | ~45,000 batch invocations | **$0.00** |
| **Model Registry** | Amazon S3 | Stores versioned `model.json` artifacts | Negligible storage (< 10 MB) | < 100 reads | **$0.00** |
| **NoSQL Store** | Amazon DynamoDB | Low-latency state store (`station_latest`) | 25 GB storage + 2.5M reads/writes | ~200,000 throttled writes | **$0.00** |
| **Web API** | Lambda Function URL | Direct HTTPS API & static file server | Zero API Gateway charges | Free with Lambda | **$0.00** |
| **Total** | — | — | — | — | **$0.00 / month** |

---

## 4. Concrete Data Contracts & Schemas

### 4.1. S3 Data Lake Partitioning
Raw GBFS snapshots are written in standard partitioned Hive paths:
```
s3://<bucket-name>/raw/gbfs/station_status/system_id=velov-lyon/year=YYYY/month=MM/day=DD/HHMMSS.json.gz
```

### 4.2. SQS Streaming Message (Per Station Event)
The Collector Lambda breaks down the raw GBFS response into individual station events:
```json
{
  "system_id": "velov-lyon",
  "station_id": "1001",
  "station_key": "velov-lyon:1001",
  "event_time_utc": "2026-10-27T08:50:00Z",
  "num_docks_available": 3,
  "num_vehicles_available": 18,
  "capacity": 22,
  "is_renting": true,
  "is_returning": true,
  "is_installed": true,
  "ingested_at": "2026-10-27T08:50:04Z"
}
```

### 4.3. DynamoDB Table Schema: `station_latest`
* **Table Name:** `station_latest`
* **Partition Key (Hash):** `station_key` (String, e.g., `"velov-lyon:1001"`)
* **Attributes:**
  * `current_docks_available` (Number)
  * `capacity` (Number)
  * `full_probability` (Number, 0.00 to 1.00)
  * `risk_level` (String: `"LOW"` | `"MEDIUM"` | `"HIGH"` | `"UNAVAILABLE"`)
  * `is_operational` (Boolean)
  * `forecast_time` (String UTC ISO 8601, $t + 20\text{ min}$)
  * `predicted_at` (String UTC ISO 8601)
  * `model_version` (String, e.g., `"v1.2.0"`)

### 4.4. API Endpoints
* `GET /`: Serves the single-page application (`map.html`).
* `GET /stations`: Returns a JSON array of all operational stations with current dock counts, geo-coordinates (`lat`, `lon`), predicted probability, and risk badge.
* `GET /predictions/{system_id}/{station_id}`: Point-query for single station status.

---

## 5. Machine Learning & Feature Specification

* **Model Algorithm:** XGBoost Classifier (Extreme Gradient Boosting on decision trees).
* **Target Variable:** $Y = 1$ if station has 0 free docks in 20 minutes, else $Y = 0$.
* **Feature Vector (18 dimensions):**
  1. `current_docks_available`
  2. `capacity`
  3. `occupancy_ratio` ($\frac{\text{bikes}}{\text{capacity}}$)
  4. `lag_15m_docks`, `lag_30m_docks`, `lag_60m_docks`
  5. `net_change_15m`, `net_change_30m`
  6. `local_hour`, `day_of_week`, `is_weekend`
  7. Geographic station metadata (`lat`, `lon`)
* **Inference Runtime:** Executed via `xgboost.Booster()` directly inside the Inference Lambda. Average execution time per 50-station batch: **< 15 ms**.
