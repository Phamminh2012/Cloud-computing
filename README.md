# GBFS Dock Forecast

Streaming lakehouse for bike-share stations: it collects live GBFS data (default: **Vélo'v, Lyon**), archives it to S3 (Bronze), scores every station with an S3-triggered Lambda, and serves a map that answers:

> *"If I ride to this destination, what's the probability the nearby stations have **zero free docks in 20 minutes**?"*

```
EventBridge 1/min ─► collector Lambda ─► S3 Bronze (raw JSON, the replay source)
                                            │  S3 ObjectCreated
                                            ▼
                         processor Lambda (reserved concurrency 1)
                           validate ─► features ─► XGBoost ─► quarantine/ (bad rows, S3)
                           state/ (per-station history, S3)
                                            │
                                            ▼
                         DynamoDB station_latest ─► API Lambda ─► map
```

The model is **pretrained on ~13 months of Lyon history** (12-minute snapshots from [bike-sharing-history](https://github.com/MaxHalford/bike-sharing-history)). On the newest 10% of rows (held out, chronological):

| Model | PR-AUC | ROC-AUC | Brier | PR-AUC on stations *not full now* |
|---|---|---|---|---|
| Persistence ("full stays full") | 0.614 | 0.877 | 0.0330 | 0.018 |
| Logistic Regression | 0.655 | 0.977 | 0.0647 | 0.256 |
| **XGBoost (promoted)** | **0.847** | **0.985** | **0.0237** | **0.319** |

Lower Brier is better. The last column shows the useful case: a station that is not full yet but will be. There the base rate is 1.8%.

## Run locally

Requires Docker (small: SeaweedFS, DynamoDB Local, Postgres, Iceberg REST) and Python 3.11+. No Kafka, no Flink.

```bash
python3 -m venv venv && venv/bin/pip install -r requirements-ml.txt
docker compose up -d --build           # storage + collector + processor + API

# pretrain (once): import history into Bronze, build gold.training_dataset, train + promote
set -a; . ./.env.example; set +a
venv/bin/python -m ml.history --months 2025-09:2026-09
venv/bin/python -m ml.build_dataset --source history --months 2025-09:2026-09
venv/bin/python -m ml.train            # writes models/production.json; the processor picks it up within 5 min
```

| What | Where |
|---|---|
| Map + API | http://localhost:8000 (`/stations`, `/predictions/{system_id}/{station_id}`) |
| Iceberg REST catalog (Postgres-backed) | http://localhost:8181 |
| S3 file browser (SeaweedFS, no login, localhost only) | http://localhost:8888/buckets/lakehouse/ |

Station probabilities appear about a minute after the first snapshot and a trained model exist. With no state, the processor warms up from the last hour of Bronze.

Tests (no Docker needed): `for t in collector.test_collector processor.test_normalize processor.test_processor features.test_station_features ml.test_labels ml.test_history ml.test_report ml.test_idempotency; do venv/bin/python -m $t; done`

Re-running `docker compose up` is safe. The processor reads every Bronze snapshot after its saved position, so a stop or crash only delays updates. To replay from Bronze, delete `state/processor/<system>.json.gz` in the bucket.

Map tiles come from OSM France (no API key) and address search from Photon, because `tile.openstreetmap.org` and Nominatim are blocked on some networks.

## Retrain the model

The archive publishes a month after it ends, so retrain once a month, on the whole history in S3, up to the last completed month. From the project root, with the stack up (`docker compose up -d`):

```bash
set -a; . ./.env; set +a                                           # once per terminal
venv/bin/python -m ml.history --months 2025-09:latest              # download months not yet in S3 (skips existing; skips a month not published yet)
venv/bin/python -m ml.build_dataset --source history --months 2025-09:latest   # rebuild gold.training_dataset (new Iceberg snapshot)
venv/bin/python -m ml.train                                        # train, evaluate, promote only if it passes the rule
```

`scripts/retrain_monthly.sh` runs all of it, and it is **safe to run as often as you like**: only one run at a time (a second one exits at once), months already in S3 are not downloaded again, the dataset is rebuilt only when its inputs changed (month files, feature version, horizon), training is skipped when the dataset snapshot already has a model, and the processor reloads `models/production.json` itself (checked every 5 minutes), so nothing is restarted. `RETRAIN_FORCE=1 scripts/retrain_monthly.sh` rebuilds and retrains anyway, which you need after editing feature or label code without bumping `FEATURE_VERSION`. `latest` means the last completed calendar month, so a month still running is never imported. Set `HISTORY_START` to change where the history begins. After `pip install -r requirements-ml.txt` (it now includes matplotlib), every `ml.train` run appends its results to `model_output/`:

| File | Content |
|---|---|
| `model_output/runs.csv` | One row per run, appended: model version, dataset snapshot, split sizes, promoted yes/no, and PR-AUC, ROC-AUC, F1, precision, recall, Brier for persistence, Logistic Regression and XGBoost |
| `model_output/history.png` | PR-AUC and ROC-AUC of every run side by side, to see whether retraining helps or the model degrades |
| `model_output/<model_version>/training_curve.png` | XGBoost log loss and PR-AUC per boosting round, train sample vs validation, with the early-stopping round |
| `model_output/<model_version>/pr_curve.png`, `roc_curve.png` | Precision-recall and ROC curves on the test set, all three models |
| `model_output/<model_version>/calibration.png`, `metadata.json` | Predicted vs observed full rate, and the run's full metadata |

Logistic Regression has no per-round loss, so the loss curve covers XGBoost only. Compare runs in `history.png` before trusting a new model: the test period moves later with each month of data, so scores are not strictly like for like.

**One command:** `python -m ml.cli retrain` (history import → dataset → train/promote); add `--force` to rebuild everything, `--start/--end YYYY-MM` for a range, `--skip-history`. `python -m ml.cli train` runs only the training step, `python -m ml.cli config` prints the effective config. `scripts/retrain_monthly.sh` now calls this.

**Config:** `config/model.json` holds the XGBoost parameters (`num_boost_round`, `early_stopping_rounds`, seed), the chronological split, the Logistic Regression baseline, and the promotion rule (`min_pr_auc`, `must_beat`). The last eval metric (logloss) drives early stopping on purpose: stopping on aucpr alone halted after ~6 trees with under-confident probabilities. The config used is stored in each run's `metadata.json`.

**Metrics log:** every run appends to `model_output/train.log` (human-readable) and `model_output/metrics.jsonl` (one JSON line per model per run: PR-AUC, ROC-AUC, precision, recall, F1, Brier, threshold, confusion matrix, not-full-now subset).

## Deploy to AWS (cheapest setup)

One Terraform stack, `infra/base`, all serverless: about **$1–2/month** idle-to-busy, mostly S3 requests. No EC2, no Kafka, no Flink.

```bash
scripts/package.sh                                   # dist/lambda.zip (collector, API) + dist/processor.zip (xgboost-cpu, numpy; ~214 MB unzipped of the 250 MB limit)
cd infra/base && terraform init && terraform apply -var alert_email=you@example.com
# -> outputs: bucket, map_url

# copy the trained model to AWS (from the local S3 store)
aws --endpoint-url http://localhost:9000 s3 cp s3://lakehouse/models/ ./dist/models --recursive
aws s3 cp ./dist/models s3://<bucket>/models --recursive

terraform apply -var alert_email=you@example.com -var collect_enabled=false   # pause collection between demos (~$0)
```

| Concern | Local | AWS |
|---|---|---|
| Collector | container loop | Lambda + EventBridge Scheduler (1/min) |
| Stream + processing | `python -m processor.processor` loop | S3 ObjectCreated → processor Lambda (concurrency 1, failures → SQS DLQ) |
| Object store | SeaweedFS | S3 |
| Catalog (training only) | Iceberg REST | Glue Data Catalog |
| Online store | DynamoDB Local | DynamoDB (on-demand) |
| API + map | container | Lambda Function URL |
| Alerts / budget | — | CloudWatch alarms → SNS email, $10 budget alert |

Not used, on purpose: MSK, Managed Flink, Kinesis (billed while idle), EC2/Fargate, NAT, API Gateway.

## Configuration

- **Containers:** `config/local.env`.
- **Host tools:** `.env.example` (Lyon values). Copy it to `.env` (gitignored) for local use.
- **Change city:** set `GBFS_URL`, `SYSTEM_ID`, `CITY_ID`, `COUNTRY` and `TIMEZONE`. No code change needed. GBFS v1, v2 and v3 are all supported. The code defaults are Lyon.
- **Forecast horizon:** `FORECAST_HORIZON_MINUTES` (default 20).

See [CODE_TRACK.md](CODE_TRACK.md) for how every part works.
