## Collector (collector/collector.py)
- Fetches the GBFS feeds. The envelope puts the whole response in `payload`, gzips it and writes it to S3 (Bronze).
- Runs as a Lambda every minute (station_status) and every hour (station_information).

## Processor (processor/processor.py)
- Replaces Kafka, Flink and the prediction worker. S3 `ObjectCreated` on a new Bronze file wakes the Lambda.
- It reads every Bronze snapshot after its saved position (`state/processor/<system>.json.gz`), so a lost event only delays an update.
- Reserved concurrency 1: snapshots are processed in order and the state file has no write race.
- Per snapshot:
    - `normalize_status`: rename fields only (processor/normalize.py).
    - `validate`: SCHEMA_* / SEMANTIC_* rules, first failure wins. Rejected rows go to `quarantine/` in S3.
    - `features.update`: same function as training, so no training-serving skew.
    - XGBoost scores all stations in one batch.
    - DynamoDB write only when docks, probability (>= 0.02) or operational status changed.
- Errors: 2 retries, then an SQS dead-letter queue and a CloudWatch alarm.
- Replay: delete the state object, the processor warms up from the last hour of Bronze.

## Scripts
- `package.sh`: builds `lambda.zip` (collector, API) and `processor.zip` (xgboost-cpu, numpy, arm64; ~214 MB of the 250 MB limit).
- `retrain_monthly.sh`: runs `ml.cli retrain`, the processor reloads the model itself.

## Features
- Feature engineering for ML (18 features).
- Docks 15 and 30 minutes ago, and the change since. 15 mins ago 12 free docks and now 0 is a higher risk.
- Step function: the value at time x is the last observation at or before x.

## ML
- history.py: import the Lyon bike-share history (2025-09 onward) into Bronze.
- build_dataset.py: replay each station's history through `update()`, add labels.
- Label: docks at t + 20 min == 0. Invalid if the system was not observed near t + 20 (stale data) or the station was not operational.

## Training
- Split by row (80 train, 10 valid, 10 test), never shuffled.
- Three models:
    - Persistence: full now -> full later.
    - Logistic regression: balanced class weight, scaler.
    - XGBoost: depth 6, learning rate 0.1, early stopping on validation logloss.
- Threshold: best F1 on validation. Config lives in `config/model.json`.

## Infra (infra/base)
- One Terraform stack, all serverless: S3, Lambdas (collector, processor, API), EventBridge, DynamoDB, SQS DLQ, alarms, budget.
- About $1-2 a month. `-var collect_enabled=false` pauses collection between demos.
- No EC2, Kafka, Flink, NAT or API Gateway.
