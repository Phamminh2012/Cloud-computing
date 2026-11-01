# IMPLEMENTATION ROADMAP & TEAM WORK BREAKDOWN

**Project:** **DockSure**  
**Goal:** Deploy a production-ready, 100% Free-Tier Serverless MLOps & Streaming MVP on AWS.

---

## 1. Repository & Git Strategy: "The Clean Branch Approach"

> [!IMPORTANT]
> **Do NOT delete Minh's commit history or create a detached personal repo!**  
> In university grading, professors inspect `git log` and GitHub Insights to measure commit frequency, code contribution percentages, and collaboration.

### Recommended Git Workflow:
1. **Archive the Current Lakehouse State:**
   ```bash
   git tag v1.0-lakehouse-legacy
   git push origin v1.0-lakehouse-legacy
   ```
2. **Create the Serverless POC Branch:**
   ```bash
   git checkout -b feature/serverless-poc
   ```
3. **Structure of the POC Directory:**
   Keep the repository clean by creating a `serverless/` folder or refactoring in place so you can experiment without breaking Minh's legacy scripts until everyone agrees to merge into `main`.

---

## 2. Preserving Core Reusable Assets (What We Keep As-Is)

The team already has high-quality code in the machine learning, feature engineering, and frontend domains. We do not throw away this work; we simply give it a serverless runtime:

| Existing Asset | Location | Why It Is Excellent & Kept As-Is |
|---|---|---|
| **Trained XGBoost Model** | `models/` & `ml/train.py` | Already trained on 13 months of Lyon history; achieves **0.847 PR-AUC**. |
| **Feature Extraction Logic** | `features/station_features.py` | Validated time-series lag math (15m, 30m, 60m) and occupancy rates. |
| **Interactive Map Frontend** | `serving/map.html` | Beautiful Leaflet.js UI with French address search, OSRM routing, and station risk coloring. |
| **GBFS v1/v2/v3 Discovery** | `collector/collector.py` | Robust parsing and exponential backoff for fetching live bike feeds. |

---

## 3. 3-Way Work Breakdown (Role Allocation)

Here is a balanced, highly coherent 3-way split where each member has an independent, prestigious cloud component to present during the oral exam:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                       MEMBRE 1: STREAMING & IAC                     │
│  • EventBridge Scheduler (1-min trigger)                                    │
│  • Collector Lambda (GBFS fetcher + S3 Gzip Data Lake sink)                │
│  • Amazon SQS FIFO Streaming Buffer (Event pub/sub & message contracts)    │
│  • Terraform Infrastructure as Code (infra/base)                            │
└──────────────────────────────────────┬──────────────────────────────────────┘
                                       │ triggers via SQS
                                       ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                     MEMBRE 2: INFERENCE & SERVING                   │
│  • Inference Lambda (SQS event consumer + XGBoost prediction runtime)       │
│  • DynamoDB Online State Store (`station_latest` schema & batch updates)    │
│  • Serverless API Lambda (Function URL + dynamic station query routing)    │
│  • Leaflet Frontend Integration & Web Presentation (`map.html`)            │
└──────────────────────────────────────┬──────────────────────────────────────┘
                                       │ loads model
                                       ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                      MEMBRE 3: MLOPS & DATA SCIENCE                  │
│  • Historical Data Pipeline (13-month Lyon archive replay)                  │
│  • Feature Store Engineering (`station_features.py` lag & rolling metrics)  │
│  • Offline Model Training, Evaluation Curves (PR-AUC, ROC-AUC, Brier)       │
│  • Model Registry packaging (S3 `production.json` + `model.json` artifact)  │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 4. Step-by-Step Implementation Roadmap (From Zero to Working MVP)

```mermaid
gantt
    title DockSure Serverless MVP Roadmap
    dateFormat  YYYY-MM-DD
    section Phase 1: Local POC
    Local SQS & XGBoost Test       :done, p1, 2026-10-27, 2d
    section Phase 2: Lambda Packaging
    Package Inference Lambda       :active, p2, 2026-10-29, 2d
    section Phase 3: Terraform IaC
    Deploy S3, SQS, DynamoDB, IaC  :p3, 2026-10-31, 2d
    section Phase 4: Integration
    Wire Lambdas & Test Map UI     :p4, 2026-11-02, 2d
    section Phase 5: Oral Defense
    Rehearsal & Architecture Deck  :p5, 2026-11-04, 2d
```

### Phase 1: Local Verification (Zero Cloud, Zero Docker)
* **Objective:** Verify you can run the XGBoost prediction and GBFS fetch in pure Python on your laptop.
* **Tasks:**
  1. Create a local Python virtualenv: `python3 -m venv venv && source venv/bin/activate`.
  2. Install lightweight dependencies: `pip install boto3 xgboost numpy requests`.
  3. Run a simple script that loads `models/production.json` and runs a mock inference on 1 station. Ensure execution time is $< 20\text{ ms}$.

### Phase 2: Package Inference Lambda
* **Objective:** Package the XGBoost runtime so it executes inside AWS Lambda (arm64 architecture).
* **Tasks:**
  1. Build a clean Lambda zip or container containing `xgboost` and `numpy`.
  2. Write `inference_lambda.py` which:
     - Receives a batch of station records from SQS.
     - Computes feature vectors.
     - Calls `booster.predict()`.
     - Writes updated records to DynamoDB `station_latest`.

### Phase 3: Terraform Deployment (`infra/serverless/`)
* **Objective:** Deploy all cloud resources in 2 minutes with one command (`terraform apply`).
* **Resources to provision:**
  1. `aws_s3_bucket.lakehouse` (Stores raw JSON data lake + model artifacts).
  2. `aws_sqs_queue.station_stream` (FIFO queue for reliable event streaming).
  3. `aws_dynamodb_table.station_latest` (On-demand NoSQL database).
  4. `aws_lambda_function.collector` & `aws_lambda_function.inference`.
  5. `aws_lambda_function.api` with `aws_lambda_function_url` enabled.
  6. `aws_scheduler_schedule` (Runs collector once per minute).

### Phase 4: Frontend Integration & End-to-End Validation
* **Objective:** Open the Lambda Function URL in a browser and watch real-time bike forecasts appear.
* **Tasks:**
  1. Open the public Function URL (e.g., `https://xyz.lambda-url.eu-west-3.on.aws/`).
  2. Confirm `map.html` renders all ~466 Lyon stations.
  3. Test French address search (e.g. "Place Bellecour") and verify closest stations are ranked by lowest risk.

### Phase 5: Oral Defense Preparation
* **Objective:** Ensure all 3 members speak fluidly about their specific layer.
* **Key Defense Talking Points:**
  * **Cost:** $0.00 bill verified in AWS Billing Console.
  * **Scalability:** System automatically scales up during peak morning hours and scales down to $0 at night.
  * **Resilience:** SQS buffers traffic surges; S3 keeps raw history immutable; DynamoDB guarantees single-digit millisecond latency.
