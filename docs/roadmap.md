# DELIVERY ROADMAP & WORK BREAKDOWN

**Project:** **DockSure**  
**Goal:** a working serverless MLOps and streaming pipeline on AWS, deployable with one Terraform command.

---

## 1. Git Strategy

1. The Lakehouse prototype (Kafka / Flink / Iceberg) stays in the history and is documented in [legacy_architecture.md](legacy_architecture.md).
2. The serverless version was built in place on feature branches (`feature/terraform-infra`, `feat/ui-redesign`) and merged into `main` through pull requests.
3. `main` always holds the version described in the [README](../README.md).

---

## 2. Assets Kept from the Prototype

| Asset | Location | Why it was kept |
|---|---|---|
| **Trained XGBoost model** | `ml/train.py`, registry under `models/` in S3 | Trained on ~13 months of Lyon history; PR-AUC 0.847. |
| **Feature logic** | `features/station_features.py` | One definition shared by training and serving (lags, 60-minute window, calendar). |
| **Map frontend** | `serving/map.html` | Leaflet UI with address search, routing and risk colouring. |
| **GBFS discovery** | `collector/collector.py` | Handles GBFS v1, v2 and v3 feeds. |

---

## 3. Work Breakdown (3 Areas)

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                      AREA 1: INGESTION & INFRASTRUCTURE                     │
│  • EventBridge Scheduler (1-minute trigger)                                 │
│  • Collector Lambda (GBFS fetch, raw gzip snapshots to S3 Bronze)           │
│  • Terraform Infrastructure as Code (infra/base)                            │
│  • Alarms, dead-letter queue, budget alert                                  │
└──────────────────────────────────────┬──────────────────────────────────────┘
                                       │ S3 ObjectCreated
                                       ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                      AREA 2: PROCESSING & MLOPS                             │
│  • Processor Lambda (validation, features, XGBoost, write throttling)       │
│  • Historical data pipeline (13-month Lyon archive)                         │
│  • Offline training and evaluation (PR-AUC, ROC-AUC, Brier, calibration)    │
│  • Model registry (S3 `production.json` + `model.json`)                     │
└──────────────────────────────────────┬──────────────────────────────────────┘
                                       │ DynamoDB station_latest
                                       ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                      AREA 3: SERVING & PRODUCT                              │
│  • API Lambda (Function URL, risk labels)                                   │
│  • Leaflet map (`map.html`): redesign, translations, routing                │
│  • Local proof of concept (`run_poc.py`)                                    │
│  • Documentation, report and presentation                                   │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 4. Phases

| Phase | Content | Result |
|---|---|---|
| **1. Local proof of concept** | Live GBFS fetch and map served from a laptop, without Docker or AWS | `run_poc.py` |
| **2. Serverless processing** | Kafka and Flink replaced by one S3-triggered Processor Lambda; XGBoost and numpy packaged for Lambda arm64 | `processor/`, `scripts/package.sh` |
| **3. Infrastructure as Code** | S3, DynamoDB, the three Lambdas, schedules, dead-letter queue, alarms and budget in one Terraform stack | `infra/base/main.tf` |
| **4. Integration** | End-to-end check: Bronze fills, DynamoDB fills, the Function URL serves the map with live risk levels | Deployed stack |
| **5. Delivery** | Measurements (reliability, latency, real cost), report, presentation | Report and slides |

### End-to-end validation checklist (phase 4)
1. `terraform apply` finishes and prints `map_url`.
2. New objects appear every minute under `bronze/gbfs/station_status/`.
3. `state/processor/velov-lyon.json.gz` exists and `station_latest` contains one item per station.
4. `map_url` shows the ~466 Lyon stations with bikes, docks and risk levels.
5. The dead-letter queue is empty and no alarm is firing.
