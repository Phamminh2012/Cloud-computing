# ARCHITECTURE DECISION RECORD (ADR)

**Project:** DockSure (Urban Bike-Share Dock Availability Predictor)  
**Status:** Accepted and implemented (`infra/base/main.tf`)  
**Context:** Cloud Computing project (CO3141)  

---

## ADR 01: Migration from Lakehouse (Kafka/Flink/Iceberg) to Serverless Event-Driven (S3/Lambda/DynamoDB)

### 1. Context & Problem Statement
The initial prototype (v1.0, see [legacy_architecture.md](legacy_architecture.md)) implemented a Medallion Lakehouse architecture:
* Apache Kafka (3 partitions) + Confluent Schema Registry
* Apache Flink 1.20 with PyFlink KeyedProcessFunctions
* Apache Iceberg tables backed by a PostgreSQL catalog and SeaweedFS/S3
* 11 concurrent Docker containers locally (~8–10 GB RAM)
* An AWS deployment requiring an EC2 `t4g.large` instance (~$58–$70/month)

This is sound at enterprise scale but a poor fit for this project:
1. **Cost:** a permanently running EC2 instance, billed whether or not anyone uses the map.
2. **Operational weight:** the local stack freezes a modest laptop.
3. **Oversized for the workload:** the Vélo'v feed is one snapshot of ~466 stations per minute. That is one small file per minute, not a stream that needs a distributed processing cluster.

---

### 2. Decision
The runtime becomes a **serverless, event-driven pipeline** in which S3 itself is the event source:

1. **Ingestion:** a **Collector Lambda**, triggered every minute by EventBridge Scheduler, archives the raw GBFS snapshot unchanged to S3 (Bronze, gzip JSON).
2. **Stream processing:** the S3 `ObjectCreated` event wakes a **Processor Lambda** that validates the snapshot, computes the 18 features and scores them with XGBoost. It replaces Kafka, both Flink jobs and the prediction worker.
3. **State:** the per-station dock history lives in one S3 object (`state/processor/<system>.json.gz`). The processor reads its position from that state, not from the event, so a lost or duplicated event only delays an update.
4. **Serving:** predictions go to **DynamoDB on-demand** (`station_latest`); an **API Lambda behind a Function URL** serves the JSON API and the map page.
5. **Kept as-is:** the trained XGBoost model (PR-AUC 0.847), the feature definitions (`features/station_features.py`, shared by training and serving) and the Leaflet map.

A queue between collector and processor (SQS FIFO fan-out, one message per station) was considered and rejected: at one snapshot per minute it adds ~466 messages per minute and a second delivery path to reason about, while the S3 notification already provides the trigger and Bronze already provides the replayable log.

---

### 3. Comparison & Trade-Off Matrix

| Evaluation Criteria | Legacy Lakehouse (v1.0) | Serverless (v2.0, implemented) | Rationale |
|---|---|---|---|
| **Monthly AWS cost** | ~$60–$80 | **~$1–2 (estimate)** | No EC2. Mostly S3 PUT requests and DynamoDB writes; ~$0 with collection paused. |
| **Event transport** | Kafka broker + Schema Registry | **S3 `ObjectCreated` notification** | The raw file is the event; nothing to operate. |
| **Stream processing** | Flink JobManager + TaskManager | **Processor Lambda** (reserved concurrency 1) | One snapshot per minute, handled in order. |
| **Processing state** | Flink keyed state + checkpoints | **One gzip JSON object in S3** | Small: 60 minutes of history per station. |
| **Model inference** | Long-running worker container | **XGBoost inside the Processor Lambda** | Model loaded once per container from `models/production.json`. |
| **Cold storage** | Iceberg + catalog | **S3 Hive-style paths** (`dt=/hour=`) | Human-readable; a lifecycle rule moves Bronze to Infrequent Access after 30 days. |
| **Failure handling** | Flink restarts / savepoints | **2 async retries, then SQS dead-letter queue**; bad rows to `quarantine/` | Replay = delete the state object. |
| **Local development** | 11 containers | `run_poc.py` (no Docker) or a small docker-compose stack | The offline training path still uses Iceberg locally. |

---

### 4. Consequences
* **Positive**
  * No always-on compute: cost follows usage and collection can be paused with one variable.
  * The whole stack is one Terraform file and deploys with one `terraform apply`.
  * Bronze is an immutable, replayable history, usable later for retraining.
* **Negative / mitigations**
  * **Strict ordering depends on reserved concurrency 1.** Some new AWS accounts cannot reserve concurrency; `processor_reserved_concurrency = -1` removes it, at the cost of a small risk of two runs overlapping.
  * **Package size:** the processor bundle (xgboost, numpy, scipy) is ~47 MB zipped and ~214 MB unzipped, under the 250 MB Lambda limit but with little margin. A container image is the fallback.
  * **Cold starts:** loading XGBoost and the model makes the first processor run slower. Riders are not affected, because the API Lambda only reads DynamoDB.
  * **Short feature windows only:** the state object keeps 60 minutes of history per station. Longer windows would need a different state store.
