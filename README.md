# GBFS Dock Forecast

Streaming lakehouse for bike-share stations: it collects live GBFS data (default: **Vélo'v, Lyon**), validates and processes it with Kafka + Flink, stores Bronze/Silver/Gold layers in Apache Iceberg, and serves a map that answers:

> *"If I ride to this destination, what's the probability the nearby stations have **zero free docks in 20 minutes**?"*

```
GBFS ─► collector ─► Bronze (S3, raw JSON)
                         │  bronze-bridge (replay = normal path)
                         ▼
                 Kafka gbfs.raw.station-status
                         │  Flink Job A: validate · quarantine · dedup
                         ▼
                 Kafka station.observations.silver (Avro) ──► Iceberg silver.*
                         │  Flink Job B: keyed state · lags · rolling stats · 5-min heartbeats
                         ▼
                 Kafka station.features.gold (Avro) ───────► Iceberg gold.station_features
                         │  prediction worker (XGBoost)
                         ▼
                 Kafka station.predictions ─► Iceberg gold.predictions
                                           └► DynamoDB station_latest ─► API + map
```

The model is **pretrained on ~13 months of Lyon history** (12-minute snapshots from [bike-sharing-history](https://github.com/MaxHalford/bike-sharing-history)). On the newest 10% of rows (held out, chronological):

| Model | PR-AUC | ROC-AUC | Brier | PR-AUC on stations *not full now* |
|---|---|---|---|---|
| Persistence ("full stays full") | 0.614 | 0.877 | 0.0330 | 0.018 |
| Logistic Regression | 0.655 | 0.977 | 0.0647 | 0.256 |
| **XGBoost (promoted)** | **0.847** | **0.985** | **0.0237** | **0.319** |

Lower Brier is better. The last column shows the useful case: a station that is not full yet but will be. There the base rate is 1.8%.

## Run locally

Requires Docker (≈8 GB RAM for Docker) and Python 3.11+.

```bash
python3 -m venv venv && venv/bin/pip install -r requirements-ml.txt
docker compose up -d --build           # whole stack; first build compiles PyFlink (~5 min)

# pretrain (once): import history into Bronze, build gold.training_dataset, train + promote
set -a; . ./.env.example; set +a
venv/bin/python -m ml.history --months 2025-09:2026-09
venv/bin/python -m ml.build_dataset --source history --months 2025-09:2026-09
venv/bin/python -m ml.train
docker compose restart prediction-worker   # picks up models/production.json
```

| What | Where |
|---|---|
| Map + API | http://localhost:8000 (`/stations`, `/predictions/{system_id}/{station_id}`) |
| Flink UI | http://localhost:8082 |
| Schema Registry | http://localhost:8085/subjects |
| Iceberg REST catalog (Postgres-backed) | http://localhost:8181 |
| S3 file browser (SeaweedFS, no login, localhost only) | http://localhost:8888/buckets/lakehouse/ |

Station probabilities appear about 10 minutes after start, once the first 5-minute heartbeats pass the watermark.

Tests (no Docker needed): `for t in collector.test_collector bridge.test_bridge features.test_station_features ml.test_labels ml.test_history ml.test_report ml.test_idempotency; do venv/bin/python -m $t; done`

Re-running `docker compose up` is safe: `kafka-init` skips existing topics and `flink-submit` skips jobs that are running or restarting.

Map tiles come from OSM France (no API key) and address search from Photon, because `tile.openstreetmap.org` and Nominatim are blocked on some networks.

Changed Flink logic, or restarted Flink without a savepoint? Run `scripts/reset_stream.sh`. It rebuilds all streaming state from Bronze and **deletes Kafka data and the streaming Iceberg tables**.

## Retrain the model

The archive publishes a month after it ends, so retrain once a month, on the whole history in S3, up to the last completed month. From the project root, with the stack up (`docker compose up -d`):

```bash
set -a; . ./.env; set +a                                           # once per terminal
venv/bin/python -m ml.history --months 2025-09:latest              # download months not yet in S3 (skips existing; skips a month not published yet)
venv/bin/python -m ml.build_dataset --source history --months 2025-09:latest   # rebuild gold.training_dataset (new Iceberg snapshot)
venv/bin/python -m ml.train                                        # train, evaluate, promote only if it passes the rule
docker compose restart prediction-worker                           # the worker loads the model at startup
```

`scripts/retrain_monthly.sh` runs all of it, and it is **safe to run as often as you like**: only one run at a time (a second one exits at once), months already in S3 are not downloaded again, the dataset is rebuilt only when its inputs changed (month files, feature version, horizon), training is skipped when the dataset snapshot already has a model, and the worker is restarted only if the production model changed. `RETRAIN_FORCE=1 scripts/retrain_monthly.sh` rebuilds and retrains anyway, which you need after editing feature or label code without bumping `FEATURE_VERSION`. `latest` means the last completed calendar month, so a month still running is never imported. Set `HISTORY_START` to change where the history begins. After `pip install -r requirements-ml.txt` (it now includes matplotlib), every `ml.train` run appends its results to `model_output/`:

| File | Content |
|---|---|
| `model_output/runs.csv` | One row per run, appended: model version, dataset snapshot, split sizes, promoted yes/no, and PR-AUC, ROC-AUC, F1, precision, recall, Brier for persistence, Logistic Regression and XGBoost |
| `model_output/history.png` | PR-AUC and ROC-AUC of every run side by side, to see whether retraining helps or the model degrades |
| `model_output/<model_version>/training_curve.png` | XGBoost log loss and PR-AUC per boosting round, train sample vs validation, with the early-stopping round |
| `model_output/<model_version>/pr_curve.png`, `roc_curve.png` | Precision-recall and ROC curves on the test set, all three models |
| `model_output/<model_version>/calibration.png`, `metadata.json` | Predicted vs observed full rate, and the run's full metadata |

Logistic Regression has no per-round loss, so the loss curve covers XGBoost only. Compare runs in `history.png` before trusting a new model: the test period moves later with each month of data, so scores are not strictly like for like.

**One command:** `python -m ml.cli retrain` (history import → dataset → train/promote); add `--force` to rebuild everything, `--start/--end YYYY-MM` for a range, `--skip-history`, or `--source silver` for your own collected data. `python -m ml.cli train` runs only the training step, `python -m ml.cli config` prints the effective config. `scripts/retrain_monthly.sh` now calls this.

**Config:** `config/model.json` holds the XGBoost parameters (`num_boost_round`, `early_stopping_rounds`, seed), the chronological split, the Logistic Regression baseline, and the promotion rule (`min_pr_auc`, `must_beat`). The last eval metric (logloss) drives early stopping on purpose: stopping on aucpr alone halted after ~6 trees with under-confident probabilities. The config used is stored in each run's `metadata.json`.

**Metrics log:** every run appends to `model_output/train.log` (human-readable) and `model_output/metrics.jsonl` (one JSON line per model per run: PR-AUC, ROC-AUC, precision, recall, F1, Brier, threshold, confusion matrix, not-full-now subset).

Retrain on your own collected data later: `python -m ml.build_dataset --source silver && python -m ml.train`.

## Deploy to AWS (cheapest setup)

Two Terraform stacks. `infra/base` stays on (~$1–3/month). `infra/session` is the Kafka/Flink box you start for a demo and destroy afterwards (~$0.08/hour, and it self-terminates after 2 h).

```bash
scripts/package.sh                                   # dist/lambda.zip + dist/repo.tar.gz
cd infra/base && terraform init && terraform apply -var alert_email=you@example.com
# -> outputs: bucket, map_url. The collector Lambda now archives Bronze every minute.

# copy the trained model to AWS (from the local S3 store)
aws --endpoint-url http://localhost:9000 s3 cp s3://lakehouse/models/ ./dist/models --recursive
aws s3 cp ./dist/models s3://<bucket>/models --recursive

cd ../session && terraform init && terraform apply  # demo: open map_url after ~10-15 min
terraform destroy                                    # stop paying
```

| Concern | Local | AWS |
|---|---|---|
| Collector | container loop | Lambda + EventBridge Scheduler (1/min) |
| Object store | SeaweedFS | S3 |
| Catalog | Iceberg REST | Glue Data Catalog |
| Kafka, Schema Registry, Flink | containers | same containers on one EC2 session box |
| Online store | DynamoDB Local | DynamoDB (on-demand) |
| API + map | container | Lambda Function URL |
| Alerts / budget | — | CloudWatch alarm → SNS email, $10 budget alert |

MSK and Managed Flink are skipped because together they cost about $850/month even when idle. The Flink jobs and Kafka topics would move to them unchanged.

## Configuration

- **Containers:** `config/local.env` (+ `config/aws.env` on the session box, written by Terraform user-data).
- **Host tools:** `.env.example` (Lyon values). Copy it to `.env` (gitignored) for local use.
- **Change city:** set `GBFS_URL`, `SYSTEM_ID`, `CITY_ID`, `COUNTRY` and `TIMEZONE`. No code change needed. GBFS v1, v2 and v3 are all supported. The code defaults are Lyon.
- **Forecast horizon:** `FORECAST_HORIZON_MINUTES` (default 20).

See [CODE_TRACK.md](CODE_TRACK.md) for how every part works.
