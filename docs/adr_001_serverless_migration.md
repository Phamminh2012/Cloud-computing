# ARCHITECTURE DECISION RECORD (ADR)

**Project:** DockSure (Urban Bike-Share Dock Availability Predictor)  
**Status:** Approved / In Progress  
**Context:** Academic Capstone / Cloud Computing Mini-Project (CO3141)  

---

## ADR 01: Migration from Lakehouse (Kafka/Flink/Iceberg) to Serverless Event-Driven (SQS/Lambda/DynamoDB)

### 1. Context & Problem Statement
The initial prototype (v1.0) implemented an enterprise-scale Medallion Lakehouse architecture featuring:
* Apache Kafka (3 partitions) + Confluent Schema Registry
* Apache Flink 1.20 with PyFlink KeyedProcessFunctions
* Apache Iceberg tables backed by a PostgreSQL catalog and SeaweedFS/S3
* 11 concurrent Docker containers locally (~8–10 GB RAM)
* An AWS deployment requiring an EC2 `t4g.large` instance (~$58–$70/month)

While technically sound for large-scale enterprise scenarios, this setup presents critical blockers for a university project:
1. **Financial Risk:** Exceeds AWS Free Tier; risks significant billing on student credit cards.
2. **Operational Fragility:** High resource consumption freezes modest student laptops.
3. **Overkill for Workload:** Lyon's Vélo'v network publishes ~466 station records once per minute (~8 events/sec), which does not justify a distributed stream-processing cluster.

---

### 2. Decision
We pivot the operational runtime to a **100% Serverless, Event-Driven Architecture**:
1. **Event Streaming:** Replace Kafka/Flink with an **Amazon SQS FIFO Queue** triggered by a lightweight **Collector Lambda**.
2. **Storage:** Replace Apache Iceberg with a direct **Amazon S3 Data Lake** (partitioned compressed JSON) for raw history.
3. **ML Inference:** Replace the long-running worker container with an **Inference Lambda (XGBoost)** consuming SQS batches.
4. **Serving:** Retain **DynamoDB On-Demand** and **Lambda Function URLs** for sub-10ms state retrieval and $0.00 idle cost.
5. **Preserved Assets:** Retain the trained XGBoost model (0.847 PR-AUC), feature mathematical definitions, and the Leaflet web UI.

---

### 3. Comparison & Trade-Off Matrix

| Evaluation Criteria | Legacy Lakehouse (v1.0) | Target Serverless (v2.0) | Rationale |
|---|---|---|---|
| **Monthly AWS Cost** | ~$60.00 – $80.00 | **$0.00 (100% Free Tier)** | Eliminates billable EC2 and provisioned instances. |
| **Local Dependencies** | 11 Docker containers (~8GB RAM) | **Zero Docker** (pure Python virtualenv) | Runs instantly on any laptop without freezing. |
| **Stream Ingestion** | Kafka broker + Schema Registry | **Amazon SQS FIFO Queue** | Native AWS managed event buffer, 1M free requests/mo. |
| **Stream Processing** | Apache Flink JobManager + TaskManager | **AWS Lambda Event Source Mapping** | Auto-scales to zero, micro-batches of 50 stations. |
| **Model Inference** | Continuous EC2 Python worker loop | **Lambda in-memory XGBoost** | Inference takes < 15ms per batch; no idle costs. |
| **Cold Analytics** | Apache Iceberg + Glue Catalog | **Amazon S3 Hive-style paths** | Simple, human-readable, zero JDBC/catalog lockups. |
| **Failure Recovery** | Flink checkpoints / savepoints | **SQS Dead Letter Queue (DLQ)** | Automated retry and quarantine out of the box. |

---

### 4. Consequences
* **Positive:**
  * Zero financial risk for team members.
  * Rapid deployment via Terraform (< 2 minutes).
  * Highly defendable academic justification: demonstrates mastery of Serverless Event-Driven design and FinOps.
* **Negative / Mitigations:**
  * Lambda cold starts (~500ms): Mitigated by keeping package size < 50MB and utilizing Lambda memory tuning.
  * Complex multi-hour tumbling windows are harder in pure Lambda: Mitigated by utilizing DynamoDB historical state lookups for lag features.
