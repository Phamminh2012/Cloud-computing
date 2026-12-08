# TECHNICAL SPECIFICATION

**Project:** **DockSure**  
**Full title:** *DockSure: A Real-Time Serverless MLOps Pipeline for Urban Bike-Share Dock Forecasting*  
**Architecture:** serverless, event-driven (AWS Lambda, S3, DynamoDB), defined in `infra/base/main.tf`  
**Deployment:** Lyon (Vélo'v, GBFS v3). The system is a Terraform variable, so another GBFS city is a configuration change.  

---

## 1. Summary & Problem Statement

Cyclists regularly reach their destination station and find **zero free docks**. DockSure publishes, for every station, a probability refreshed every minute:

$$\mathbb{P}(\text{Available Docks at } t + 20\text{ min} = 0)$$

The project covers the three course themes:
1. **Data streaming:** minute-level ingestion and event-driven processing of each snapshot.
2. **MLOps:** one feature definition shared by training and serving, chronological offline training, a versioned model registry, online inference.
3. **Serverless computing:** no always-on server; measured cost of about **$3 per month**, and about $0 with collection paused.

---

## 2. Architecture

```mermaid
flowchart TD
    subgraph Ingestion ["1. Ingestion & data lake"]
        Sched["EventBridge Scheduler (status: 1 min, information: 1 h)"] --> Col["Collector Lambda"]
        GBFS["GBFS API (Vélo'v Lyon)"] --> Col
        Col -->|raw snapshot .json.gz| Bronze[("S3 bronze/gbfs/")]
    end

    subgraph Processing ["2. Processing & inference"]
        Bronze -->|s3:ObjectCreated on station_status| Proc["Processor Lambda (validate, 18 features, XGBoost)"]
        Models[("S3 models/production.json")] -->|loaded once per container| Proc
        Proc <-->|history + position| State[("S3 state/processor/")]
        Proc -->|rejected rows| Quar[("S3 quarantine/")]
        Proc -->|throttled writes| DDB[("DynamoDB station_latest")]
        Proc -.->|after 2 failed retries| DLQ["SQS dead-letter queue"]
    end

    subgraph Serving ["3. API & map"]
        DDB --> Api["API Lambda (Function URL)"]
        Bronze -->|latest station_information| Api
        Api --> Web["Leaflet map (map.html)"]
    end
```

---

## 3. AWS Services & Cost

| Layer | Service | Role | Monthly volume |
|---|---|---|---|
| Scheduling | EventBridge Scheduler | Triggers the collector (`rate(1 minute)`, `rate(1 hour)`) | ~44,000 invocations |
| Ingestion | Lambda `collector` (256 MB, arm64) | Fetches GBFS, writes the raw snapshot to S3 | ~44,000 runs |
| Data lake | S3 | Bronze snapshots, processor state, models, quarantine | ~44,000 Bronze PUTs; Bronze moves to Infrequent Access after 30 days |
| Processing | Lambda `processor` (512 MB, arm64) | Validation, features, XGBoost, DynamoDB writes | ~43,000 runs |
| Online store | DynamoDB on-demand | One item per station (`station_latest`) | Writes only when a rider would see a change |
| API | Lambda `api` + Function URL | JSON API and the map page | On demand |
| Reliability | SQS, CloudWatch alarms, SNS, AWS Budgets | Dead-letter queue, error alarms by e-mail, budget alert | — |

**Cost:** about **$3 per month** (measured over the first three days of the live deployment: $0.23 of usage in 62 hours). Lambda and EventBridge stay within the free allowances; the bill is mostly DynamoDB writes and S3 PUT requests. `-var collect_enabled=false` disables the schedules, which stops every Lambda run.

---

## 4. Data Contracts

### 4.1. Bronze layout (S3)
The collector stores each feed response unchanged, wrapped in an envelope (`system_id`, `city_id`, `country`, `timezone`, `ingested_at`, `payload`):
```
s3://<bucket>/bronze/gbfs/<feed>/system_id=velov-lyon/dt=YYYY-MM-DD/hour=HH/YYYYMMDDTHHMMSSffffffZ.json.gz
```
`<feed>` is `station_status` (every minute) or `station_information` (every hour).

### 4.2. Other S3 prefixes
| Prefix | Content |
|---|---|
| `state/processor/<system_id>.json.gz` | Processor state: last processed Bronze key, per-station dock history (60 min), last published values |
| `models/<version>/model.json`, `models/<version>/metadata.json` | Model registry |
| `models/production.json` | Pointer to the production model (`model_version`, `model_key`, `feature_version`, `forecast_horizon_minutes`) |
| `quarantine/system_id=<system_id>/` | Rows rejected by validation, with an error code (expire after 30 days) |

### 4.3. Validation rules (processor)
A station row is rejected with the first failing code: `SCHEMA_MISSING_ID`, `SCHEMA_INVALID_EVENT_TIME`, `SCHEMA_INVALID_NUM_DOCKS_AVAILABLE`, `SCHEMA_INVALID_NUM_VEHICLES_AVAILABLE`, `SCHEMA_INVALID_OPERATIONAL_FLAG`, `SEMANTIC_EMPTY_ID`, `SEMANTIC_NEGATIVE_DOCKS`, `SEMANTIC_NEGATIVE_VEHICLES`, `SEMANTIC_NEGATIVE_CAPACITY`, `SEMANTIC_EVENT_TIME_IN_FUTURE`.

### 4.4. DynamoDB table `station_latest`
* **Partition key:** `station_key` (String, `"<system_id>:<station_id>"`, e.g. `"velov-lyon:1001"`)
* **Attributes:**
  * `system_id`, `station_id` (String)
  * `current_docks_available`, `current_vehicles_available`, `capacity` (Number)
  * `full_probability` (Number, 0 to 1, 4 decimals)
  * `is_operational` (Boolean: installed, renting, returning and not stale)
  * `prediction_time`, `forecast_time` (`prediction_time` + 20 min), `predicted_at` (String, UTC ISO 8601)
  * `forecast_horizon_minutes` (Number)
  * `model_version`, `feature_version` (String)
* **Write throttling:** an item is rewritten only when docks, bikes, operational status or the probability (by ≥ 0.02) changed.

### 4.5. API
* `GET /`: the map page (`map.html`).
* `GET /stations`: every station with a usable location. Reference data (name, `lat`, `lon`, capacity) is merged with the station's latest DynamoDB item, plus `num_docks_available`, `num_vehicles_available` and `risk`.
* `GET /predictions/{system_id}/{station_id}`: the latest prediction for one station.

`risk` is a business rule computed by the API, not stored: `HIGH` if the probability is ≥ 0.6, `MEDIUM` if ≥ 0.3, else `LOW`; `UNAVAILABLE` if the station is not operational, `UNKNOWN` if it has no prediction yet.

---

## 5. Machine Learning

* **Algorithm:** XGBoost binary classifier (hyperparameters in [`config/model.json`](../config/model.json)).
* **Target:** $Y = 1$ if the station has 0 free docks 20 minutes later, else $Y = 0$.
* **Training data:** ~13 months of Lyon history (public archive, 12-minute snapshots), chronological train / validation / test split.
* **Features (18, `features/station_features.py`, version `station_features_v1`):**
  1. Current state: `num_docks_available`, `num_vehicles_available`, `capacity`, `occupancy_ratio`, `docks_ratio`
  2. Lags: `docks_lag_15m`, `docks_lag_30m`, `delta_docks_15m`, `delta_docks_30m`
  3. 60-minute window (time-weighted): `mean_docks_60m`, `min_docks_60m`, `max_docks_60m`, `std_docks_60m`
  4. Calendar (station local time): `local_hour`, `local_day_of_week`, `is_weekend`, `sin_hour`, `cos_hour`
* **Training-serving consistency:** the same `update()` function builds features offline and in the Processor Lambda. The processor refuses a model whose `feature_version` or horizon differs from its own.
* **Results (held-out test set):** PR-AUC 0.847, ROC-AUC 0.985, Brier 0.0237; curves in `model_output/<version>/`.
* **Inference:** `xgboost.Booster` inside the Processor Lambda, one call per snapshot (all stations at once).
