# DockSure 🚲

> **A Real-Time Serverless MLOps Pipeline for Urban Bike-Share Dock Forecasting**  
> *100% Cloud-Native, Event-Driven Serverless Architecture, no always-on server (~$1–2/month).*

[![AWS cost](https://img.shields.io/badge/AWS_cost-~%241--2%2Fmonth-success?logo=amazon-aws)](docs/technical_spec.md)
[![Architecture](https://img.shields.io/badge/Architecture-Serverless_Event--Driven-blue?logo=serverless)](docs/adr_001_serverless_migration.md)
[![Target City](https://img.shields.io/badge/City-Lyon_(V%C3%A9lo'v)-orange)](https://api.cyclocity.fr/contracts/lyon/gbfs/v3/gbfs.json)
[![Model](https://img.shields.io/badge/Model-XGBoost_(PR--AUC_0.847)-success?logo=scikit-learn)](config/model.json)

---

## 1. The Problem

In high-density urban bike-share networks (such as **Vélo'v in Lyon** or Vélib' in Paris), cyclists regularly experience the "full dock frustration": you pedal 20 minutes to your destination only to find **zero free docks**, forcing you into unplanned detours.

**DockSure** solves this by delivering real-time probabilistic forecasts:
$$\mathbb{P}(\text{Available Docks at } t + 20\text{ min} = 0)$$

If a station has a high probability ($\ge 60\%$) of being full upon arrival, the cyclist is proactively alerted and guided to the lowest-risk neighboring station.

---

## 2. Serverless Event-Driven Architecture

Instead of running 24/7 server clusters (like Kafka or Flink), DockSure uses an **event-driven, serverless pipeline** that auto-scales on demand:

```
GBFS Feed ──► Collector Lambda (1/min) ──► Bronze Data Lake (S3 raw .json.gz)
                                                │
                                                ▼ (s3:ObjectCreated)
                                      Processor Lambda (XGBoost)
                                                │ (write-throttled)
                                                ▼
                                      DynamoDB station_latest
                                                │
                                                ▼
                                      API Lambda (Function URL) ──► Interactive Web Map
```

### Key Architectural Choices:
1. **S3-Triggered Processing:** New snapshots in Bronze wake the **Processor Lambda** via S3 `ObjectCreated` events. No polling servers, no idle cost.
2. **Stateful Feature Extraction:** Station history is maintained in an S3 state object (`state/processor/<system>.json.gz`), providing historical lags (15m, 30m) without database overhead.
3. **Write Throttling:** DynamoDB updates are emitted only when dock counts change, operational status flips, or predicted probability moves by $\ge 2\%$.
4. **Resilience & Quarantine:** Malformed records route to `quarantine/` in S3; processing failures route to an SQS Dead-Letter Queue (DLQ).
5. **FinOps & Cost:** Estimated AWS cost is **~$1–2/month** (mostly S3 PUT requests and DynamoDB writes; zero EC2). Pausing collection (`-var collect_enabled=false`) stops every Lambda run and brings it to about **$0**.

---

## 3. Machine Learning Benchmark (XGBoost)

The production model is **pretrained on ~13 months of Lyon history** (12-minute snapshots from [bike-sharing-history](https://github.com/MaxHalford/bike-sharing-history)). On the held-out 10% chronological test set:

| Model | PR-AUC | ROC-AUC | Brier Score | PR-AUC on stations *not full now* |
|---|---|---|---|---|
| Persistence ("full stays full") | 0.614 | 0.877 | 0.0330 | 0.018 |
| Logistic Regression (Baseline) | 0.655 | 0.977 | 0.0647 | 0.256 |
| **XGBoost (Production)** | **0.847** | **0.985** | **0.0237** | **0.319** |

*Lower Brier score is better. The last column shows the most critical rider scenario: a station that currently has docks, but will be completely full in 20 minutes.*

---

## 4. Quickstart: Run Locally

### Option A: Standalone Instant PoC (Zero Docker, Zero AWS)
You can run the interactive map on live Lyon data in **5 seconds** without Docker. This PoC replaces the XGBoost model with a simple heuristic (`predict_saturation_probability` in `run_poc.py`); the real model runs in Option B and on AWS:

```bash
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
python run_poc.py
```
Open **http://localhost:8000** to view all ~466 live Lyon stations, color-coded risk levels, and bike routing.

---

### Option B: Local Containerized Stack
Runs the storage and serverless emulation locally (SeaweedFS, DynamoDB Local, Postgres, Iceberg REST):

```bash
docker compose up -d --build           # storage + collector + processor + API

# Pretrain & build dataset (once)
set -a; . ./.env.example; set +a
venv/bin/python -m ml.cli retrain --start 2025-09 --end 2026-09
```

| Service | Port / URL |
|---|---|
| **Web Map & API** | http://localhost:8000 (`/stations`, `/predictions/{system_id}/{station_id}`) |
| **S3 Browser (SeaweedFS)** | http://localhost:8888/buckets/lakehouse/ |
| **Iceberg REST Catalog** | http://localhost:8181 |

---

## 5. Model Retraining (MLOps Pipeline)

Retrain with a single command on historical or collected data:
```bash
python -m ml.cli retrain                     # automated import -> dataset -> train -> promote
python -m ml.cli retrain --force             # rebuild and retrain everything
python -m ml.cli config                      # display active hyperparameter config
```

* **Configuration:** [`config/model.json`](config/model.json) defines XGBoost hyperparameters (depth 6, eta 0.1, logloss early stopping), chronological train/val/test splits, and automated promotion thresholds (`min_pr_auc: 0.3`).
* **Evaluation Artifacts:** Each run saves ROC, PR, calibration, and training curves into `model_output/<version>/`, logging metrics to `model_output/metrics.jsonl`.

### Reproduce the published model

From a clean clone (needs Docker, Python 3.14 and internet):
```bash
scripts/reproduce_training.sh
```
It starts a throwaway SeaweedFS + Iceberg stack (compose project `velov-repro`, ports 19000/18181, removed at the end), installs the exact training environment from `requirements-ml.lock` into `.repro/venv`, imports the months 2025-09..2026-09, rebuilds the dataset, trains, and prints the metrics next to [`xgb-20261014152311`](model_output/xgb-20261014152311/metadata.json). It exits non-zero if test PR-AUC differs by more than 0.001.

* **Data:** each history month is checked against [`config/history_sha256.json`](config/history_sha256.json); if the archive republishes a pinned month, `ml.history` stops (`HISTORY_ALLOW_CHANGED=1` downgrades that to a warning).
* **Seed:** `xgboost.seed` (0) in `config/model.json`, also used for the train-curve sample. `tree_method: hist` is multithreaded; float sums can differ in the last bits across CPUs or thread counts. To rule that out, add `"nthread": 1` to `xgboost.params` (slower).

---

## 6. Deploy to AWS

Deploy the entire stack with a single Terraform command (default region: `eu-west-3`, Paris, close to the Lyon feed; override with `-var region=...`):

```bash
# 1. Package Lambda deployment bundles
scripts/package.sh                           # dist/lambda.zip (collector, API) + dist/processor.zip (XGBoost)

# 2. Deploy Infrastructure
cd infra/base
terraform init
terraform apply -var alert_email=you@example.com
# Outputs: bucket name and public map_url

# 3. Copy the trained model from the local stack (Option B, after `ml.cli retrain`) to the AWS bucket
AWS_ACCESS_KEY_ID=local AWS_SECRET_ACCESS_KEY=local \
  aws s3 cp s3://lakehouse/models ./models --recursive --endpoint-url http://localhost:9000
aws s3 cp ./models s3://<bucket>/models --recursive
# The processor needs models/production.json and models/<version>/model.json.

# Pause collection between demos (about $0):
terraform apply -var alert_email=you@example.com -var collect_enabled=false
```

Notes:
* The map shows predictions about one hour after the first deployment: the processor needs 60 minutes of snapshots for its window features.
* If `terraform apply` fails on the processor's reserved concurrency (new accounts with a concurrency quota of 10), add `-var processor_reserved_concurrency=-1`.
* Tests run as plain modules, for example `python -m processor.test_processor`.

---

## 7. Project Documentation (`docs/`)

The full engineering and academic documentation is organized in [`docs/`](docs/):

| Document | Description |
|---|---|
| **[docs/technical_spec.md](docs/technical_spec.md)** | **Technical Specification:** Architecture, AWS services and cost, data contracts, DynamoDB design, API endpoints and model features. |
| **[docs/adr_001_serverless_migration.md](docs/adr_001_serverless_migration.md)** | **Architecture Decision Record (ADR):** Trade-off analysis justifying the move from Kafka/Flink to S3-triggered Lambdas. |
| **[docs/ui_ux_improvements.md](docs/ui_ux_improvements.md)** | **UI/UX Audit & Product Evolution:** Analysis of departure vs. arrival workflows, dynamic ETA horizons, and navigation handoff. |
| **[docs/roadmap.md](docs/roadmap.md)** | **Delivery Roadmap & Work Breakdown:** 5 project phases and the 3 work areas. |
| **[docs/code_track.md](docs/code_track.md)** | **Code Track:** File-by-file walkthrough of ingestion, processor, features and the model CLI, in data-flow order. |
| **[docs/legacy_architecture.md](docs/legacy_architecture.md)** | **Legacy Architecture Reference:** Full technical documentation of the initial Flink/Kafka/Iceberg prototype (v1.0). |

---

## 8. Repository Structure

```text
.
├── docs/                 <- Specifications, ADR, UI/UX audit, and delivery roadmap
├── collector/            <- GBFS ingestion Lambda (hourly info + minutely status)
├── processor/            <- S3-triggered event processor, validation, features & XGBoost
├── features/             <- Mathematical time-series feature engineering (18 features)
├── ml/                   <- Offline dataset building, XGBoost training CLI, and reporting
├── serving/              <- Interactive Leaflet Web GIS (map.html) and Serverless API handler
├── infra/base/           <- 100% Serverless Terraform IaC (S3, Lambdas, DynamoDB, SQS DLQ)
├── config/               <- Model hyperparameters (config/model.json) & environment files
├── run_poc.py            <- Standalone local PoC runner (Zero-Docker, Zero-Cloud)
└── requirements.txt      <- Minimal Python dependencies
```
