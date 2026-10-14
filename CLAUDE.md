# CLAUDE.md

## Project Overview

This project is a **local-first, cloud-deployable streaming lakehouse application** for bike-sharing station data using GBFS.

The system continuously collects GBFS snapshots, publishes station-level events to Kafka, validates and processes them with Apache Flink, persists trustworthy historical data in a Bronze/Silver/Gold lakehouse built on Apache Iceberg, and later supports an ML model that predicts whether a destination station will have **zero available docks 20 minutes in the future**.

ML is a downstream capability of the data platform, not the organizing principle of the whole architecture.

The target architecture must:

- work locally first
- preserve the same logical interfaces when moved to AWS
- separate streaming transport, stream processing, lakehouse storage, online serving, and ML concerns
- retain raw source data for replay and reproducibility
- use explicit schema contracts and validation
- avoid unnecessary infrastructure such as CDC, Kubernetes, or a feature-store platform unless a real requirement appears

---

## 1. Core Prediction Target

The primary ML target is binary classification.

For station `s` at time `t`:

```text
target = 1 if num_docks_available(s, t + 20 minutes) == 0
target = 0 otherwise
```

The prediction output represents:

```text
P(station has zero available docks in 20 minutes)
```

Example:

```json
{
  "system_id": "citibike",
  "station_id": "123",
  "forecast_horizon_minutes": 20,
  "full_probability": 0.84
}
```

Do not redefine the primary prediction target without explicit instruction.

Do not treat `is_returning == false` as equivalent to a full station. A station may reject returns because of maintenance, closure, or other operational restrictions.

---

## 2. GBFS Source Rules

GBFS is a **real-time snapshot source**, not a historical database.

The platform must create its own historical record by continuously archiving and processing snapshots.

Primary GBFS sources:

```text
station_information
station_status
```

`station_information` is relatively slow-changing reference data.

Important fields include:

```text
system_id
station_id
name
lat
lon
capacity
```

`station_status` is the main real-time stream.

Important fields include:

```text
num_vehicles_available
num_docks_available
is_renting
is_returning
is_installed
last_reported
```

Optional fields such as disabled bikes/docks may be retained when available.

Never assume `station_id` is globally unique.

Use:

```text
(system_id, station_id)
```

as the logical station identifier.

For multi-city data, also retain:

```text
country
city_id
system_id
station_id
```

Do not force `station_information` and `station_status` into one raw schema. They represent different source entities and change at different rates.

---

## 3. Time Handling

All event timestamps must be normalized to UTC for storage and stream processing.

Preferred field:

```text
event_time_utc
```

Also retain enough timezone metadata to derive local temporal features.

For ML features, derive:

```text
local_hour
local_minute
local_day_of_week
is_weekend
```

Do not use UTC hour as the primary time-of-day feature for multi-city models.

Always distinguish:

```text
event_time
    when the source says the event occurred

ingested_at
    when the collector received/stored the event

processed_at
    when the stream processor emitted the transformed event
```

Never use future information when calculating features for time `t`.

---

## 4. Target Architecture

The target logical architecture is:

```text
                              GBFS APIs
                                  |
                                  v
                              Collector
                                  |
                    +-------------+-------------+
                    |                           |
                    v                           v
            Raw snapshot archive          Kafka raw events
                 BRONZE                         |
                                                v
                                      Flink validation job
                                      - schema validation
                                      - semantic validation
                                      - normalization
                                      - deduplication
                                      - event-time handling
                                         /            \
                                        /              \
                                       v                v
                              quarantine topic     Kafka silver events
                                                        |
                                                        +-------> SILVER ICEBERG
                                                        |
                                                        v
                                               Flink feature job
                                               - keyed state
                                               - lag features
                                               - rolling windows
                                               - trends
                                                        |
                                                        +-------> GOLD ICEBERG
                                                        |
                                                        v
                                               Kafka feature events
                                                        |
                                                [ML phase later]
                                                        |
                                                        v
                                                Prediction worker
                                                        |
                                             Kafka prediction events
                                               /                  \
                                              /                    \
                                             v                      v
                                    GOLD predictions         Online store
                                                                    |
                                                                    v
                                                              Prediction API
                                                                    |
                                                                    v
                                                               Map frontend
```

The architecture contains four distinct concerns:

```text
Streaming transport     Kafka
Stream computation      Flink
Historical/lakehouse    Iceberg + object storage
Online serving          API + low-latency online store
```

Do not make any one component responsible for all four concerns.

---

## 5. Collector Rules

A separate collector service polls GBFS endpoints.

Default polling interval:

```text
~60 seconds
```

Make the polling interval configurable.

The collector is responsible for:

- HTTP calls
- retry/backoff
- source identification
- basic response validation
- ingestion timestamps
- archiving the original GBFS JSON snapshot to Bronze
- converting dynamic station status into normalized station-level producer records where appropriate
- publishing to Kafka

The collector must **not** become the main business-processing layer.

Do not put rolling calculations, feature generation, complex filtering, or model inference into the collector.

Prefer one Kafka event per station observation for downstream station-level processing.

Example normalized producer event:

```json
{
  "system_id": "citibike",
  "city_id": "new_york",
  "station_id": "123",
  "event_time_utc": "2026-10-02T10:31:00Z",
  "num_vehicles_available": 11,
  "num_docks_available": 3,
  "is_renting": true,
  "is_returning": true
}
```

The full source JSON must still be retained separately in Bronze for replay/debugging.

**Decision (cost):** the collector writes Bronze only (Lambda, no VPC/NAT, always on). A separate `bronze-bridge` reads Bronze and publishes normalized station events to Kafka. The Kafka/Flink box runs only during short sessions and catches up from Bronze, so replay is the normal path. Locally, SeaweedFS stands in for S3 because MinIO no longer publishes public images.

---

## 6. Kafka Responsibilities

Kafka is the durable event-stream backbone.

Use Kafka for:

- decoupling producers and consumers
- buffering events
- replaying station observations
- distributing events between services
- isolating Flink processing from collectors and downstream consumers
- distributing feature and prediction events later

Suggested topic boundaries:

```text
gbfs.raw.station-status
station.observations.silver
station.features.gold
station.predictions
station.quarantine
```

Exact names are configurable.

Partition station-level topics using a stable station key derived from:

```text
(system_id, station_id)
```

so that events for the same station are routed consistently.

Kafka does not poll GBFS APIs and does not replace the lakehouse.

---

## 7. Schema Contracts and Schema Evolution

Schema validation is a first-class requirement.

The schema definitions stored in the repository are the source of truth.

Example layout:

```text
schemas/
  station_observation_v1.avsc
  station_feature_v1.avsc
  prediction_v1.avsc
```

Preferred Kafka contract format:

```text
Avro + Schema Registry
```

Raw GBFS snapshots remain JSON in Bronze.

Normalized Kafka events use explicit versioned contracts.

At minimum, `StationObservationV1` should define:

```text
system_id                  string      required
city_id                    string      required
station_id                 string      required
event_time_utc             timestamp   required
num_vehicles_available     int         required
num_docks_available        int         required
capacity                    int|null    optional
is_renting                  boolean     required
is_returning                boolean     required
is_installed                boolean|null optional
schema_version              string      required
```

Schema evolution must be intentional.

Prefer backward-compatible additions such as optional fields.

Do not silently change field meaning or incompatible field types.

Registry-specific code must be isolated behind adapters where practical so local development is not tightly coupled to AWS-specific schema APIs.

---

## 8. Validation Layers

Do not treat validation as one generic `is_valid()` check.

Use separate validation stages.

### 8.1 Structural validation

Validate that the record conforms to the expected schema.

Examples:

```text
station_id exists
num_docks_available is an integer
event_time_utc is a valid timestamp
```

### 8.2 Semantic validation

Validate that values make sense for the domain.

Examples:

```text
num_docks_available >= 0
num_vehicles_available >= 0
capacity >= 0 when present
system_id != ""
station_id != ""
event_time_utc is not unreasonably far in the future
```

Do not automatically drop a record only because:

```text
num_docks_available + num_vehicles_available > capacity
```

Real GBFS systems may contain inconsistent capacity data. Flag questionable records when appropriate and keep the rule configurable.

### 8.3 Operational validity

A record may be structurally and semantically valid but still unsuitable for normal demand modeling.

Examples:

```text
is_installed == false
station shutdown
maintenance state
is_returning == false
stale observation
```

These records may remain in Silver with quality/operational flags but should normally be excluded from supervised training for the standard full-station target.

---

## 9. Quarantine and Bad-Record Handling

Do not silently discard invalid records.

Invalid records should be routed to a quarantine path.

Conceptually:

```text
raw event
   |
   v
validation
   |\
   | \ invalid
   |  v
   | quarantine
   |
   v
silver
```

Quarantine records should include:

```text
original_event
error_type
error_code
source_topic
schema_version
system_id when known
station_id when known
failed_at
pipeline_version
```

Track metrics such as:

```text
schema_failure_count
semantic_failure_count
invalid_event_rate
duplicate_rate
late_event_rate
```

---

## 10. Flink Responsibilities

Apache Flink is the stateful stream-processing engine.

Use Flink for:

- schema-aware stream validation
- semantic validation
- normalization
- event-time processing
- watermark handling where required
- deduplication
- operational-state tagging/filtering
- keyed station state
- sliding/tumbling windows
- lag features
- rolling statistics
- station trends
- occupancy calculations
- online feature generation

Use event time for stream semantics when the source timestamp is reliable.

Handle late events explicitly rather than assuming arrival order equals event order.

Flink should not be used merely because the project contains streaming data. Its justification is stateful/event-time computation and reusable streaming transformations.

---

## 11. Flink Job Boundaries

Prefer multiple focused jobs over one giant job.

### Job A: Raw to Silver

```text
Kafka raw
   |
   v
schema validation
semantic validation
normalization
deduplication
event-time handling
   |
   +---- invalid ---> quarantine
   |
   v
Kafka silver
   |
   v
Silver Iceberg
```

### Job B: Silver to Features

```text
Kafka silver
   |
   v
keyBy(system_id, station_id)
   |
station state
lag calculations
rolling windows
trends
temporal features
   |
   +----> Gold Iceberg
   |
   v
Kafka feature events
```

Feature functions should be implemented as independently testable pure logic where possible.

Do not bury all feature equations inside Flink-specific infrastructure code.

---

## 12. Medallion Lakehouse Architecture

The lakehouse uses Bronze, Silver, and Gold layers.

### Bronze: source truth

Purpose:

```text
What did the external source actually send us?
```

Bronze stores original or minimally wrapped GBFS JSON.

Example logical layout:

```text
bronze/
  gbfs/
    station_information/
    station_status/
```

Bronze characteristics:

- immutable/append-oriented
- original JSON preserved
- includes ingestion metadata
- replayable
- not considered clean or trusted

Do not convert Bronze to CSV.

### Silver: canonical trusted data

Purpose:

```text
What is our validated, normalized representation of the domain?
```

Core Silver tables:

```text
silver.stations
silver.station_observations
```

Silver characteristics:

- typed fields
- validated schemas
- normalized UTC timestamps
- canonical `(system_id, station_id)` keys
- deduplicated observations
- quality metadata
- operational status retained

Silver is the trust boundary for downstream processing.

### Gold: consumer-ready data

Purpose:

```text
What data is ready for a specific analytical, ML, or serving consumer?
```

Expected Gold tables:

```text
gold.station_features
gold.training_dataset
gold.predictions
```

Additional Gold tables may be created only for clear consumer needs.

---

## 13. Apache Iceberg Rules

Use Apache Iceberg as the primary table format for Silver and Gold.

Physical data files should normally be Parquet.

Conceptually:

```text
GBFS JSON
   |
   v
Bronze raw JSON
   |
   v
Flink
   |
   v
Iceberg table
   |
   +-- metadata/snapshots/manifests
   +-- Parquet data files
```

Do not confuse:

```text
JSON        source/transport representation
Parquet     columnar physical file format
Iceberg     table format and metadata/transaction layer
```

Prefer Iceberg because the project is Flink/Kafka-first and should remain portable across local development and AWS.

Do not introduce Delta Lake unless the architecture explicitly changes toward a Spark/Databricks-centered platform.

Use Iceberg snapshots to support:

- reproducible training datasets
- time travel/debugging
- safe table evolution
- traceable model-data lineage

Partition using fields that match real query/access patterns such as date and possibly city/system.

Avoid over-partitioning and tiny-file explosions.

---

## 14. Local Lakehouse Layout

For local development, use object-storage semantics instead of relying on arbitrary local folders as the long-term design.

Preferred local components:

```text
MinIO                  object storage
Apache Iceberg         table format
Iceberg REST Catalog   local catalog
```

Logical databases/namespaces:

```text
bronze
silver
gold
```

Example tables:

```text
silver.stations
silver.station_observations
gold.station_features
gold.training_dataset
gold.predictions
```

The local design should preserve the interfaces that will later map to S3 + Glue on AWS.

---

## 15. ML Feature Engineering

Prefer temporal and station-state features over unnecessarily complex models.

Core current-state features:

```text
num_docks_available
num_vehicles_available
capacity
occupancy_ratio
```

Example:

```text
occupancy_ratio = num_vehicles_available / capacity
```

Handle missing or zero capacity safely.

Recommended lag features:

```text
docks_lag_1m
docks_lag_5m
docks_lag_10m
docks_lag_15m
```

Use timestamps, not assumed row positions.

Recommended change features:

```text
delta_docks_5m
delta_docks_10m
delta_docks_15m
```

Recommended rolling features:

```text
mean_docks_5m
mean_docks_15m
std_docks_15m
min_docks_15m
max_docks_15m
```

Temporal features:

```text
local_hour
local_day_of_week
is_weekend
sin_hour
cos_hour
```

Feature definitions must be shared or derived from the same tested transformation logic between online and offline paths where practical.

Avoid training-serving skew.

---

## 16. Label Generation

Training labels must be generated using an observation near `t + forecast_horizon`.

Conceptually:

```text
features at time t
       |
       v
find observation around t + 20 minutes
       |
       v
label = num_docks_available == 0
```

Do not use a simple row shift unless sampling is guaranteed to be perfectly fixed.

Use timestamp-based matching with a configurable tolerance around the target future timestamp.

Records without a sufficiently close future observation should normally be excluded from supervised training.

Label generation is primarily an offline dataset-building concern and does not need to block the live prediction path.

---

## 17. Invalid Operational States

Be careful with:

```text
is_installed
is_renting
is_returning
```

A station that cannot accept returns should not automatically be labeled as a station that became full.

Training data should exclude or separately classify cases caused by:

- maintenance
- station shutdown
- unavailable station
- `is_returning == false`
- stale observations
- known invalid source states

Do not allow operational outages to contaminate the normal demand prediction target.

---

## 18. Model Selection

ML is intentionally a smaller downstream part of the project.

Start simple.

Baseline:

```text
Logistic Regression
```

Primary tabular model:

```text
XGBoost
```

or:

```text
LightGBM
```

Do not introduce LSTM, Transformer, Temporal Fusion Transformer, or similar deep-learning models unless there is enough historical data and a clear experimental reason.

The primary project value is the streaming/lakehouse architecture, not model novelty.

---

## 19. Training Split Rules

Never randomly shuffle time-series observations for final evaluation.

Do not use:

```python
train_test_split(..., shuffle=True)
```

for the final temporal evaluation.

Use chronological splits.

Example:

```text
Weeks 1-3 -> training
Week 4    -> validation
Week 5    -> test
```

The test set must occur after the training set.

The evaluation must simulate:

```text
past -> predict future
```

---

## 20. Evaluation Metrics

Do not rely on accuracy alone.

Full stations may be relatively rare.

Track:

```text
Precision
Recall
F1-score
PR-AUC
ROC-AUC
Confusion Matrix
Calibration metrics
```

Pay particular attention to recall for the positive class:

```text
station becomes full
```

because the product should warn a rider before they arrive at a destination with no available dock.

---

## 21. Offline Training and Online Inference

The system uses an offline-training / online-inference pattern.

### Offline path

```text
Silver/Gold Iceberg history
        |
        v
build gold.training_dataset
        |
        v
train candidate model
        |
        v
evaluate
        |
        v
register approved model
```

Training code may read Iceberg through an appropriate engine/library and materialize data into Pandas, Polars, Arrow, Spark, or another supported in-memory/distributed representation as needed.

Do not export Iceberg data to CSV merely for model training.

### Online path

```text
Kafka station observations
        |
        v
Flink feature generation
        |
        v
Kafka feature events
        |
        v
prediction worker
        |
        v
latest prediction
```

The online path uses an already-trained approved model.

Do not retrain the model in the request path.

---

## 22. Prediction Events

Prediction output should be treated as a first-class event/data product.

Recommended event:

```json
{
  "system_id": "citibike",
  "station_id": "123",
  "prediction_time": "2026-10-07T14:30:00Z",
  "forecast_time": "2026-10-07T14:50:00Z",
  "forecast_horizon_minutes": 20,
  "current_docks_available": 3,
  "full_probability": 0.81,
  "model_version": "xgb-v4"
}
```

Prediction events may be written to both:

```text
Gold Iceberg            historical evaluation and analytics
Online store            low-latency application serving
```

---

## 23. Online Serving Store

Iceberg is the historical/analytical system of record. It is not the preferred low-latency request-time database for the map UI.

When the application UI phase begins, maintain the latest station state and latest prediction in an online store.

Local candidates:

```text
Redis
```

AWS candidates:

```text
DynamoDB
or
ElastiCache/Redis-compatible service
```

The online store should be keyed by:

```text
(system_id, station_id)
```

and contain only the latest information needed by the application.

Do not query historical Iceberg tables for every map click.

---

## 24. Prediction API

Keep the API simple and serving-focused.

Example:

```http
GET /predictions/{system_id}/{station_id}
```

Recommended response:

```json
{
  "system_id": "citibike",
  "station_id": "123",
  "prediction_time": "2026-10-02T17:00:00Z",
  "forecast_horizon_minutes": 20,
  "current_docks_available": 4,
  "full_probability": 0.84,
  "model_version": "v1.3"
}
```

Risk labels such as:

```text
LOW
MEDIUM
HIGH
```

belong to the application/business-rule layer, not inside the model.

Thresholds must be configurable.

---

## 25. Map Application

The final user-facing demonstration is an interactive map.

The map combines:

```text
open-source map data
+
GBFS station coordinates/metadata
+
latest station status
+
latest 20-minute prediction
```

The map data itself is a presentation-layer dependency and should not be pushed through Kafka/Flink/Iceberg unless there is a separate analytical requirement.

MVP user flow:

```text
open map
   |
   v
view stations
   |
   v
choose/click destination station
   |
   v
request latest station state + prediction
   |
   v
display current dock availability
and probability of zero docks in 20 minutes
```

A later extension may recommend nearby lower-risk stations.

Do not change the prediction horizon dynamically based on travel time in the MVP. Keep the default 20-minute target until the baseline system is proven.

---

## 26. Model Retraining and Drift

Do not assume a model must be retrained only because a fixed amount of time has passed.

Use a hybrid strategy:

```text
scheduled retraining
+
production monitoring
+
optional early retraining when degradation is detected
```

Recommended initial schedule:

```text
retrain candidate every 4-8 weeks
```

Make the cadence configurable.

Monitor feature/data drift such as:

```text
num_docks_available distribution
occupancy_ratio distribution
delta_docks_5m distribution
mean_docks_15m distribution
station activity
hour/day mix
```

Also monitor realized production performance by joining predictions at time `t` with actual observations near `t + 20 minutes`.

Track rolling metrics such as:

```text
precision
recall
F1
PR-AUC
calibration
false-negative rate
```

Drift alone does not automatically mean the model is bad. Performance degradation matters more than distribution change by itself.

A newly trained model must not automatically replace production.

Use:

```text
train challenger
      |
      v
evaluate
      |
      v
compare with required thresholds / current production model
      |
      v
register candidate
      |
      v
promote only if acceptable
```

---

## 27. Model and Dataset Reproducibility

Each trained model should record:

```text
model_version
training_start
training_end
training_table
training_dataset_snapshot_id
feature_version
algorithm
hyperparameters
evaluation_metrics
git_commit
created_at
```

For Iceberg-backed training data, record the Iceberg snapshot ID used for the training dataset when practical.

Example:

```text
model_version = xgb_v12
training_table = gold.training_dataset
training_dataset_snapshot_id = 918273645
feature_version = station_features_v3
git_commit = 8ac92da
```

Predictions should include `model_version` for traceability.

---

## 28. Multi-City Design

The architecture must support multiple GBFS systems without requiring separate downstream codebases for every city.

Prefer configuration:

```yaml
systems:
  - system_id: system_a
    city_id: city_a
    timezone: America/New_York
    gbfs_url: ...

  - system_id: system_b
    city_id: city_b
    timezone: Europe/Paris
    gbfs_url: ...
```

Adding another city should primarily involve configuration rather than duplicated source code.

Do not attempt to ingest every GBFS system globally for the MVP.

Prefer 1 city first, then 2-3 cities after the end-to-end pipeline works.

---

## 29. Data Quality and Data SLOs

Monitor data health separately from infrastructure health.

Useful data-quality metrics include:

```text
freshness
completeness
schema validity
semantic validity
duplicate rate
late-event rate
missing-capacity rate
feature freshness
```

Example SLO ideas:

```text
silver freshness        99% of accepted observations processed within 2 minutes
invalid event rate      < configurable threshold
feature freshness       latest features within configurable delay from source
```

Exact thresholds should be based on observed source behavior rather than invented prematurely.

---

## 30. Observability

Monitor three layers separately.

### Infrastructure/streaming

```text
collector failures
Kafka producer/consumer errors
consumer lag
Flink checkpoint health
Flink restart count
processing latency
object-store write failures
```

### Data quality

```text
schema failures
semantic failures
duplicates
late events
freshness
missing observations
```

### ML

```text
prediction distribution
feature drift
realized recall/precision
calibration
model version distribution
```

Use structured logs.

Example:

```json
{
  "system_id": "citibike",
  "station_id": "123",
  "event_time_utc": "...",
  "component": "feature_processor",
  "pipeline_version": "...",
  "message": "feature event generated"
}
```

Avoid relying primarily on unstructured `print()` statements.

---

## 31. Local-First Development Environment

The first complete implementation runs locally.

Recommended local stack:

```text
Docker Compose

Kafka
Schema Registry
Flink JobManager
Flink TaskManager
MinIO
Iceberg REST Catalog
Collector
Prediction/API service when needed
Redis when map-serving phase begins
```

Optional later local components:

```text
MLflow
Prometheus
Grafana
metadata/governance UI
```

Do not require Kubernetes for local development.

Do not start every optional service on day one.

---

## 32. AWS Migration Strategy

The local architecture should migrate to AWS by replacing infrastructure implementations while preserving logical interfaces.

Preferred mapping:

| Concern | Local | AWS |
|---|---|---|
| Collector scheduling | cron/container loop | EventBridge Scheduler |
| Collector compute | Python process/container | Lambda or container service |
| Kafka | local Kafka | Amazon MSK / MSK Serverless |
| Stream processing | local Flink | Managed Service for Apache Flink |
| Schema registry | local registry | AWS Glue Schema Registry |
| Object storage | MinIO | Amazon S3 |
| Table format | Apache Iceberg | Apache Iceberg |
| Catalog | Iceberg REST Catalog | AWS Glue Data Catalog |
| SQL/debugging | DuckDB/engine of choice | Athena |
| Online store | Redis | DynamoDB or managed Redis-compatible store |
| Logs/metrics | local stack | CloudWatch |
| Training | local container/script | SageMaker job or container workload if justified |
| Secrets | local environment | Secrets Manager / Parameter Store |

The application must not require a full rewrite to migrate.

Prefer configuration/adapters for environment-specific details.

---

## 33. Governance

Governance should begin with lightweight enforceable controls, not a large governance platform.

Required foundations:

```text
versioned schemas
dataset ownership
data classification where relevant
quality rules
retention rules
Iceberg snapshot history
model/data version traceability
access controls
structured audit/logging
```

Initial AWS governance can rely on:

```text
S3
Glue Data Catalog
IAM
```

Add Lake Formation or a metadata platform later only if the project needs stronger centralized governance, discovery, or fine-grained access control.

Do not introduce a governance product only to add another box to the architecture diagram.

---

## 34. CDC Policy

CDC is **not part of the current architecture**.

GBFS provides HTTP snapshots rather than database transaction logs, so CDC does not solve a current source-ingestion problem.

Do not add Debezium, database WAL/binlog capture, or Flink CDC unless a future transactional database becomes a real source whose row-level changes must be propagated.

If such a requirement appears later, evaluate CDC then.

---

## 35. Configuration and Secrets

Centralize configuration such as:

```text
GBFS URLs
Kafka brokers
topic names
bucket names
catalog settings
forecast horizon
risk thresholds
polling intervals
model version
schema registry endpoint
```

Use configuration files and/or environment variables.

Never commit:

```text
API keys
passwords
cloud credentials
private certificates
Kafka credentials
```

Do not scatter environment-specific values throughout business logic.

---

## 36. Testing Priorities

Prioritize tests for:

1. GBFS parsing and normalization
2. schema contract validation
3. semantic validation
4. station key generation
5. timestamp handling
6. deduplication
7. lag calculations
8. rolling-window calculations
9. missing-observation handling
10. operational-state filtering
11. Silver/Gold table writes
12. label generation
13. prediction schema
14. model loading/inference
15. online-store update behavior when introduced

Feature transformation logic must be testable independently from Kafka and Flink infrastructure where possible.

Also add integration tests at important boundaries:

```text
collector -> Kafka
Kafka -> Flink
Flink -> Iceberg
Flink -> quarantine
features -> prediction worker
prediction worker -> online store
```

---

## 37. Avoid Data Leakage

Never use future information to produce features for time `t`.

A feature for prediction at `t` may only use data available at or before `t`.

Future observations may only be used to construct labels and later evaluate predictions.

Be especially careful with:

```text
rolling windows
backfills
interpolation
normalization
aggregation
target encoding
```

Any preprocessing learned from data must be fit using training data only.

---

## 38. Naming Conventions

Prefer descriptive names.

Good:

```text
num_docks_available
docks_lag_5m
mean_docks_15m
full_probability
forecast_horizon_minutes
event_time_utc
ingested_at
processed_at
schema_version
pipeline_version
```

Avoid vague names such as:

```text
value
data
result
status2
prediction_data
temp
```

unless they are clearly local and short-lived variables.

---

## 39. Forecast Horizon

Default forecast horizon:

```text
20 minutes
```

Do not scatter the literal value `20` throughout the implementation.

Use configuration:

```text
FORECAST_HORIZON_MINUTES=20
```

Design APIs, label-generation code, and model metadata so additional horizons can be added later.

Do not implement arrival-time-dependent dynamic horizons in the MVP.

---

## 40. Development Sequence

For each new capability, prefer:

```text
1. Define input/output contract
2. Implement pure transformation logic
3. Add unit tests
4. Integrate with Kafka/Flink/Iceberg
5. Add structured logging and metrics
6. Add integration tests
7. Document configuration
```

Do not build infrastructure-heavy code before the core transformation logic is independently testable.

Recommended project sequence:

```text
Phase 1
GBFS collector
Kafka ingestion
Bronze raw archive

Phase 2
Schema registry/contracts
Flink validation
quarantine
Silver Iceberg

Phase 3
Flink stateful feature engineering
Gold station_features

Phase 4
Offline label generation
Logistic Regression baseline
XGBoost
model evaluation/versioning

Phase 5
Online prediction worker
online store
Prediction API

Phase 6
Open-source map UI
station visualization
20-minute destination-risk prediction

Phase 7
Drift/performance monitoring
scheduled challenger retraining
AWS deployment
```

---

## 41. MVP Priorities

For the first working local version, prioritize:

```text
1. One GBFS provider
2. Collector
3. Bronze raw JSON archive
4. Kafka ingestion
5. Versioned station schema
6. Flink validation + normalization
7. Quarantine path
8. Silver Iceberg station observations
9. Flink feature generation
10. Gold Iceberg station features
```

Then add ML:

```text
11. Label-generation pipeline
12. Logistic Regression baseline
13. XGBoost
14. Model metadata/versioning
15. Prediction worker/API
```

Then add product/UI capabilities:

```text
16. Online latest-state/prediction store
17. Open-source map UI
18. Destination-station prediction display
```

Then add platform maturity:

```text
19. Multi-city ingestion
20. Drift/performance monitoring
21. Scheduled retraining
22. AWS deployment
23. Stronger governance/lineage if justified
24. Nearby lower-risk station recommendations
```

Do not prematurely build advanced components before the end-to-end path works.

---

## 42. Primary Architectural Principles

When making implementation decisions, optimize for:

```text
correctness
replayability
schema safety
streaming semantics
clear data-quality boundaries
historical reproducibility
portable infrastructure interfaces
ML validity
simple local deployment
low-friction AWS migration
clear separation of concerns
```

The purpose of this project is not simply to demonstrate Kafka, Flink, Iceberg, or ML independently.

The end-to-end goal is:

> Continuously transform external GBFS JSON snapshots into validated, replayable, trustworthy streaming and lakehouse data products, and later use those products to serve reliable 20-minute-ahead station-full predictions through an interactive map application.

Every major component must have a clear reason to exist.

Do not add CDC, Kubernetes, Spark, a feature-store platform, a governance suite, or another distributed system unless a concrete requirement justifies it.
