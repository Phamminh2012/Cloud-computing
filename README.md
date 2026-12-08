# DockSure 🚲

> **Will my bike-share station be full when I arrive?**  
> A serverless AWS pipeline that forecasts, every minute, the risk that each station has no free dock 20 minutes from now. No always-on server, about $1–2 per month.

[![Live demo: open the map](https://img.shields.io/badge/%E2%96%B6_LIVE_DEMO-Open_the_map-2563eb?style=for-the-badge)](https://wxaikm4fnmut7slxdfujveurom0srgap.lambda-url.eu-north-1.on.aws/)

[![AWS cost](https://img.shields.io/badge/AWS_cost-~%241--2%2Fmonth-success?logo=amazon-aws)](docs/technical_spec.md)
[![Architecture](https://img.shields.io/badge/Architecture-Serverless_Event--Driven-blue?logo=serverless)](docs/adr_001_serverless_migration.md)
[![Data](https://img.shields.io/badge/Data-GBFS_(any_city)-orange)](https://gbfs.org/)
[![Model](https://img.shields.io/badge/Model-XGBoost_(PR--AUC_0.847)-success?logo=scikit-learn)](config/model.json)

[![DockSure web map: live stations in Lyon, a planned route and the three recommended arrival docks with their risk of being full](docs/images/docksure-map.png)](https://wxaikm4fnmut7slxdfujveurom0srgap.lambda-url.eu-north-1.on.aws/)

*The live map: every station coloured by its risk of being full in 20 minutes, and for a planned trip, the arrival docks ranked from safest to riskiest. The demo is the stack described below, deployed on AWS and refreshed every minute; it stays online until the course grading is over.*

> [!IMPORTANT]
> **DockSure works with any city, not only Lyon.** It reads **GBFS**, the open standard that hundreds of bike-share systems publish worldwide. **To plug in another city, change the source feed: one Terraform variable, no code change in the pipeline.** Lyon (Vélo'v) is only our example. See [Use another city](#use-another-city).

**Course:** CO3141 Cloud Computing, HCMUT, semester 261.

**Team:**
* Phạm Quang Minh
* Phan Quý Khang
* Morel Pierre Louis

---

## 1. The Problem

In high-density urban bike-share networks (such as **Vélo'v in Lyon** or Vélib' in Paris), cyclists regularly experience the "full dock frustration": you pedal 20 minutes to your destination only to find **zero free docks**, forcing you into unplanned detours.

**DockSure** solves this by delivering real-time probabilistic forecasts:
$$\mathbb{P}(\text{Available Docks at } t + 20\text{ min} = 0)$$

If a station has a high probability ($\ge 60\%$) of being full upon arrival, the cyclist is proactively alerted and guided to the lowest-risk neighboring station.

---

## 2. Serverless Event-Driven Architecture

Instead of running server clusters 24/7 (our first prototype used Kafka and Flink), DockSure is an **event-driven, serverless pipeline**: each step is a function that runs only when there is something to do.

```mermaid
flowchart LR
    SCH(["EventBridge Scheduler"]) -. "every minute" .-> C
    G["GBFS feed (any city)"] --> C["Collector Lambda"]
    C --> B[("S3 Bronze: raw snapshots")]
    B -- "ObjectCreated event" --> P["Processor Lambda: validation, 18 features, XGBoost"]
    P --> D[("DynamoDB: station_latest")]
    P -. "failed runs" .-> Q[["SQS dead-letter queue"]]
    D --> A["API Lambda (public Function URL)"]
    A --> M["Web map"]
```

### AWS services used

| Service | Role in DockSure | Why this choice |
|---|---|---|
| **EventBridge Scheduler** | Starts the collector every minute (station status) and every hour (station list). | A managed timer: no server to keep awake. |
| **Lambda** (3 functions, Python 3.12, arm64) | Collector, processor (features + XGBoost) and API. | Runs only when triggered and is billed per millisecond. |
| **S3** | Raw snapshots (`bronze/`), the model (`models/`), the processor state and rejected records (`quarantine/`). | Cheap, durable storage that also emits the event waking the processor. Snapshots move to Infrequent Access after 30 days. |
| **DynamoDB** (on-demand) | `station_latest`: the latest prediction of each station, read by the API. | Millisecond reads by key, pay per request, nothing to size. |
| **Lambda Function URL** | Public HTTPS address of the API and the map. | No API Gateway or load balancer to pay for. |
| **SQS** | Dead-letter queue for processor runs that failed. | Nothing is lost silently; failures can be inspected and replayed. |
| **CloudWatch + SNS** | Logs (kept 7 days), error alarms on the collector and the processor, e-mail to the team. | We are told when the pipeline breaks. |
| **AWS Budgets** | E-mail when the forecast monthly spend passes 80% of $10. | Protects against a surprise bill. |
| **IAM** | One role per function, limited to what that function needs. | Least privilege. |

Everything is created by one **Terraform** stack (32 resources), so the whole system can be rebuilt or destroyed with one command.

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

## 5. Model Retraining

The model is retrained with one command, from the import of the history to the promotion of the new model:
```bash
python -m ml.cli retrain
```
A new model is promoted only if it passes the thresholds set in [`config/model.json`](config/model.json), which also holds the hyperparameters and the chronological train / validation / test split. Each run saves its ROC, precision-recall, calibration and training curves in `model_output/<version>/`.

The published model can be rebuilt from a clean clone with `scripts/reproduce_training.sh`. Details, and how to deploy a retrained model: [docs/model_training.md](docs/model_training.md).

---

## 6. Deploy to AWS

One Terraform stack ([`infra/base/main.tf`](infra/base/main.tf), 32 resources) creates everything: the S3 bucket, the DynamoDB table, the three Lambdas, the two schedules, the public Function URL, the dead-letter queue, the alarms and the budget alert.

**Requirements:** an AWS account, AWS CLI v2 with working credentials, Terraform (tested with 1.9), Python with `pip`, and `zip`.

```bash
# 1. Build the two Lambda packages
scripts/package.sh                 # dist/lambda.zip (collector, API) + dist/processor.zip (processor + XGBoost)

# 2. Create the infrastructure (about 2 minutes)
cd infra/base
terraform init
terraform apply -var alert_email=you@example.com
# Outputs: bucket (the S3 bucket name) and map_url (the public map)

# 3. Upload the trained model (the published model is versioned in this repository)
cd ../..
aws s3 cp tests/fixtures/models s3://<bucket>/models --recursive
```

Then confirm the subscription e-mail sent by AWS (otherwise no alert is delivered) and open `map_url`.

| Variable | Default | Purpose |
|---|---|---|
| `region` | `eu-west-3` | AWS region. Paris is the closest to the Lyon feed. |
| `alert_email` | (required) | Receives the error alarms and the budget alert. |
| `collect_enabled` | `true` | `false` disables the schedules: no Lambda runs, cost about $0. |
| `processor_reserved_concurrency` | `1` | Set to `-1` on accounts whose Lambda concurrency quota is 10 (new accounts), which cannot reserve concurrency. |
| `monthly_budget_usd` | `10` | An e-mail is sent when the forecast spend passes 80% of this amount. |

**Our deployment** runs in `eu-north-1` (Stockholm), the only region our AWS account allows, with:
```bash
terraform apply -var region=eu-north-1 -var alert_email=... -var processor_reserved_concurrency=-1
```

**What to expect after `apply`:**
* Within a minute, the collector writes its first snapshot under `bronze/gbfs/station_status/`, which triggers the processor.
* The processor needs the model: run step 3 right after `apply`. Until then its runs fail and land in the dead-letter queue; it catches up on the next snapshot once the model is there.
* The map shows every station with a prediction from the first processed snapshot. The lag and 60-minute window features are complete after one hour of collection, so predictions are at full quality from then on.

**Check the deployment:**
```bash
aws s3 ls s3://<bucket>/bronze/gbfs/station_status/ --recursive | tail -3   # one new object per minute
aws logs tail /aws/lambda/gbfs-lakehouse-processor --since 10m              # "snapshot processed", scored: ~467
aws dynamodb scan --table-name station_latest --select COUNT                # one item per station
curl -s <map_url>stations | head -c 300                                     # JSON with risk levels
```

### Use another city

The feed is one Terraform variable, `system`. Put it in a file, for example `newyork.tfvars`:
```hcl
system = {
  gbfs_url  = "https://gbfs.citibikenyc.com/gbfs/gbfs.json"
  system_id = "citibike-nyc"
  city_id   = "nyc"
  country   = "US"
  timezone  = "America/New_York"
}
```
```bash
terraform apply -var alert_email=you@example.com -var-file=newyork.tfvars
```
The collector, the processor, the features and the API contain nothing specific to Lyon, and they accept GBFS 1.x, 2.x and 3.0. We checked this by running the unchanged code and the published model on the live feeds of New York (GBFS 2.x, 2,520 stations) and Toulouse (GBFS 3.0, 466 stations): every station was scored, none rejected.

Two things remain tuned for Lyon:
* **The model** was trained on Lyon history. Its 18 features are generic (docks, capacity, recent trend, local time), so it runs on any city, but its accuracy is only measured on Lyon. For another city, retrain on that city's history (`HISTORY_CITY` and `HISTORY_PROVIDER`, section 5).
* **The web map** opens centred on Lyon, hides stations outside the Lyon area and searches French addresses. These are a few lines in [`serving/map.html`](serving/map.html).

**Stop or remove:**
```bash
terraform apply -var alert_email=you@example.com -var collect_enabled=false   # pause (about $0)
aws s3 rm s3://<bucket> --recursive && terraform destroy -var alert_email=you@example.com   # remove everything
```

To deploy a model you retrained yourself, or to build the processor package inside the official Lambda image, see [docs/model_training.md](docs/model_training.md).

---

## 7. Tests

Nine test modules, run as plain Python modules (no test runner):
```bash
for m in collector.test_collector processor.test_normalize processor.test_processor \
         features.test_station_features ml.test_config ml.test_history \
         ml.test_idempotency ml.test_labels ml.test_report; do
  python -m $m || break
done
```
The `ml.*` tests other than `ml.test_config` need the training dependencies (`pip install -r requirements-ml.txt`).

---

## 8. Project Documentation (`docs/`)

The full engineering and academic documentation is organized in [`docs/`](docs/):

| Document | Description |
|---|---|
| **[docs/technical_spec.md](docs/technical_spec.md)** | **Technical Specification:** Architecture, AWS services and cost, data contracts, DynamoDB design, API endpoints and model features. |
| **[docs/adr_001_serverless_migration.md](docs/adr_001_serverless_migration.md)** | **Architecture Decision Record (ADR):** Trade-off analysis justifying the move from Kafka/Flink to S3-triggered Lambdas. |
| **[docs/ui_ux_improvements.md](docs/ui_ux_improvements.md)** | **UI/UX Audit & Product Evolution:** Analysis of departure vs. arrival workflows, dynamic ETA horizons, and navigation handoff. |
| **[docs/roadmap.md](docs/roadmap.md)** | **Delivery Roadmap & Work Breakdown:** 5 project phases and the 3 work areas. |
| **[docs/model_training.md](docs/model_training.md)** | **Model Training:** Retraining commands, reproducing the published model, deploying a retrained model. |
| **[docs/code_track.md](docs/code_track.md)** | **Code Track:** File-by-file walkthrough of ingestion, processor, features and the model CLI, in data-flow order. |
| **[docs/legacy_architecture.md](docs/legacy_architecture.md)** | **Legacy Architecture Reference:** Full technical documentation of the initial Flink/Kafka/Iceberg prototype (v1.0). |

---

## 9. Repository Structure

```text
.
├── docs/                 <- Specifications, ADR, model training guide, UI/UX audit and roadmap
├── collector/            <- GBFS ingestion Lambda (hourly info + minutely status)
├── processor/            <- S3-triggered event processor, validation, features & XGBoost
├── features/             <- Mathematical time-series feature engineering (18 features)
├── ml/                   <- Offline dataset building, XGBoost training CLI, and reporting
├── serving/              <- Interactive Leaflet Web GIS (map.html) and Serverless API handler
├── infra/base/           <- 100% Serverless Terraform IaC (S3, Lambdas, DynamoDB, SQS DLQ)
├── scripts/              <- Packaging, reproducible training and offline processor test
├── tests/fixtures/       <- Published model and one real snapshot, used by tests and deployment
├── model_output/         <- Evaluation curves and metadata of the published model
├── config/               <- Model hyperparameters (config/model.json) & environment files
├── run_poc.py            <- Standalone local PoC runner (Zero-Docker, Zero-Cloud)
└── requirements.txt      <- Minimal Python dependencies
```

---

## 10. Use of AI Tools

We used AI coding assistants (mainly Claude) during this project. We prefer to say clearly what they did and what we did.

**What the AI tools were used for**
* **Code:** writing and refactoring parts of the code from our specifications, and adapting it when we moved from the Kafka/Flink prototype to the serverless version.
* **Review before deployment:** comparing the code, the Terraform stack and the documentation, and listing what did not match. The proposed fixes were read, tested and then deployed by us.
* **Documentation:** checking the technical statements and figures against the code, and help with the English wording.

**What the members of the group did**
* Choosing the topic, the data source and the target (a full station 20 minutes ahead).
* The architecture decisions, including the move from an always-on cluster to S3-triggered Lambdas, and the cost analysis behind it.
* Training and evaluating the model, and choosing what to keep.
* Creating the AWS accounts, deploying the stack, and checking on the real deployment that each part works.
* Deciding, for each suggestion of a tool, to keep it or not.

The AI tools were a help, but the choices and the final work are ours. Each member is responsible for their part and is able to explain it.
