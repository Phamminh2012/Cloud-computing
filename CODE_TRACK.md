# Code Track

How each part works, in data-flow order. Architecture rules live in [CLAUDE.md](CLAUDE.md); how to run is in [README.md](README.md).

```
collector/ ─► bridge/ ─► flink/jobs (A → B → C) ─► serving/worker ─► serving/api + map
                              ▲            ▲
                    schemas/ (contracts)   features/ (shared feature math) ◄── ml/ (offline training)
```

## Folder map

| Path | Role |
|---|---|
| `collector/` | Polls GBFS, writes raw snapshots to Bronze. Lambda handler + local loop. |
| `bridge/` | Replays Bronze into Kafka as one raw event per station (normalizes field names only). |
| `schemas/` | Avro contracts: `StationObservationV1`, `StationFeatureV1`, `PredictionV1` (source of truth). |
| `features/` | Pure feature logic shared by Flink (online) and training (offline). |
| `flink/` | Flink image + jobs A (validate/dedup), B (features), C (Iceberg sinks) + `submit.sh`. |
| `ml/` | History import, labels, `gold.training_dataset` builder, training/evaluation/promotion. |
| `serving/` | Prediction worker (Kafka → model → Kafka + DynamoDB), API Lambda, map page. |
| `iceberg-rest/` | Dockerfile for the local Iceberg REST catalog (fixture image + Postgres driver). |
| `config/` | Container env (`local.env`), SeaweedFS S3 identities. |
| `infra/base` | Always-on AWS: S3, Glue DBs, DynamoDB, collector + API Lambdas, scheduler, alarm, budget. |
| `infra/session` | Ephemeral EC2 box running the streaming containers. |
| `scripts/` | `package.sh` (deploy artifacts), `reset_stream.sh` (rebuild stream state from Bronze). |
| `check_gbfs.py` | Feed health check: prints every field of each feed, flags missing fields / staleness. |
| `docker-compose.yml` / `.aws.yml` | Local stack / AWS session override. |

---

## 1. Collector: `collector/collector.py`

- `fetch(url)`: HTTP GET with 3 retries and exponential backoff.
- `feed_urls(discovery)`: reads `gbfs.json`. Handles v1/v2 (`data.<lang>.feeds`) and v3 (`data.feeds`).
- `validate()`: basic response check only (`last_updated` parses, `data.stations` is a list). Real validation happens in Flink.
- `last_updated_epoch()`: v1/v2 send POSIX seconds; v3 sends RFC 3339 strings.
- `envelope()`: wraps the **unchanged** payload with `system_id, country, city_id, timezone, feed, source_url, ingested_at`.
- `bronze_key()`: `bronze/gbfs/<feed>/system_id=<id>/dt=YYYY-MM-DD/hour=HH/<ingested_at>.json.gz`, all in UTC. Keys sort by time, which the bridge relies on.
- `handler(event)`: Lambda entry; `event.feeds` selects `station_status` (every minute) or `station_information` (hourly).
- `main()`: local loop with the same cadence. Station information is retried until it succeeds.
- **Design decision:** the collector writes **Bronze only**. Kafka publishing is the bridge's job, so the Kafka/Flink box can be off and catch up later. The Lambda needs no VPC or NAT.

## 2. Bronze bridge: `bridge/bridge.py`

- **Main loop:** lists new Bronze keys after its checkpoint (`list_objects_v2` + `StartAfter`). It merges `station_status` and `station_information` keys in snapshot-time order, so each status snapshot gets the capacity that was current at that moment.
- **`normalize_status()`:** one event per station, renames only. `num_bikes_*` becomes `num_vehicles_*` (v3 naming), 0/1 becomes a boolean, and `last_reported` becomes UTC `event_time_utc`. **Bad values pass through unchanged** so Flink can quarantine them.
- **`normalize_information()`:** station reference rows. v3 names arrive as a list of translations; the first is taken.
- **Kafka:** produces to `gbfs.raw.station-status` and `gbfs.raw.station-information`, keyed by `system_id:station_id` so each station keeps its order within one partition.
- **Checkpoint:** `s3://.../bridge/checkpoint/<system>.json` stores the last published key. It is written only after every message of the snapshot is confirmed delivered (`Sender.flush_or_raise()` raises on any delivery failure or flush timeout, so the checkpoint never moves past an undelivered message; at-least-once delivery, Job A dedups). A full producer queue (`BufferError`) is retried, not fatal. With no checkpoint, it starts `BRIDGE_DEFAULT_LOOKBACK_HOURS` back.

## 3. Contracts: `schemas/*.avsc`

- Registered in Schema Registry by the producers: Flink for silver/features, the worker for predictions.
- Job A's DDL mirrors `station_observation_v1.avsc` column by column. Job B builds its sink table **from** `station_feature_v1.avsc` (`avro_columns()`), so the two cannot drift apart.
- Evolution rule: add optional fields (`["null", T]`, default `null`) and bump `schema_version`. Never change a field's meaning.

## 4. Flink

`flink/Dockerfile` = Flink 1.20 + PyFlink (compiled for arm64) + Kafka, Avro-Confluent, Iceberg 1.9, AWS bundle and Hadoop client jars. `submit.sh` substitutes env vars into the SQL with `envsubst`, checks that every required variable is set, and skips jobs that are already up. `is_running` counts `RUNNING`, `RESTARTING`, `CREATED`, `INITIALIZING` and `RECONCILING`, so re-running `flink-submit` never starts a duplicate of a job that is restarting. `kafka-init` uses `--create --if-not-exists`, so it is also safe to re-run.

### Job A: `job_a_raw_to_silver.sql` (raw → Silver | quarantine)

1. **Read** each Kafka value as one raw string, so malformed JSON can be quarantined instead of silently skipped.
2. **Structural parsing:** `JSON_VALUE ... RETURNING INT/BOOLEAN NULL ON ERROR` turns anything unparseable into NULL.
3. **Validation:** `CASE` rules where the first match wins. `SCHEMA_*` codes are structural (invalid JSON, missing IDs, bad timestamps or counts). `SEMANTIC_*` codes are domain rules (empty IDs, negative docks/vehicles/capacity, event time more than `FUTURE_TOLERANCE_MINUTES` after ingestion).
4. **Flags, not rejections:**
   - `capacity_mismatch`: docks + vehicles > capacity. Real GBFS data is inconsistent, so this is flagged, never dropped.
   - `is_stale`: `last_reported` older than `STALE_AFTER_MINUTES`. The default is 3 days, because `last_reported` only moves when a station changes, so a quiet station is hours "old" overnight and still valid.
5. **Dedup:** `ROW_NUMBER() OVER (PARTITION BY system_id, station_id, event_time_utc ORDER BY proc_time)` keeps the first copy. GBFS repeats the same `last_reported` on every poll, so Silver is **change-only**.
6. **Station information branch:** the same job also reads `gbfs.raw.station-information` (consumer group `job-a-stations`) and validates it the same way. Rejected: invalid JSON, missing IDs (`SCHEMA_*`), empty IDs, negative capacity and **invalid location** (`SEMANTIC_INVALID_LOCATION`: out of range, or exactly lat/lon 0,0, which is how the Lyon feed represents a nameless placeholder station). The bridge re-publishes the latest snapshot whenever it restarts, so rows are deduplicated on `(system_id, station_id, ingested_at)`. Valid rows go to `station.stations.silver` (JSON, keyed by `station_key`), rejected ones to quarantine with `source_topic = gbfs.raw.station-information`.
7. **Outputs:**
   - Silver goes to `station.observations.silver` as Avro, keyed by `station_key`.
   - Failures go to `station.quarantine` as JSON with `original_event, error_type, error_code, source_topic, schema_version, ids, failed_at, pipeline_version`.

### Job B: `job_b_features.py` (Silver → features)

- `keyBy(station_key)` → `StationFeatures` (KeyedProcessFunction). The state holds the station's recent `(epoch, docks)` history and its last observation.
- **Feature math:** each observation calls `features.station_features.update()`, the same function training uses.
- **Heartbeats:** Silver is change-only, so a quiet station would never get fresh features. An event-time timer re-emits features every `HEARTBEAT_MINUTES`, using the last known value at the timer time. That matches the step-function semantics the features already use.
  - The event-time clock is the snapshot `ingested_at`, with a watermark declared in the source DDL (`ingested_at - WATERMARK_DELAY_MINUTES`). Replays are therefore deterministic.
- **Out of order:** a real change that arrives after a heartbeat for a later time is applied 1 s after it, not dropped (metric `out_of_order_observations`).

### Job C: `job_c_lakehouse_sinks.sql` (Kafka → Iceberg)

- Creates catalog `lakehouse`: the REST catalog locally, `GlueCatalog` on AWS. Only `ICEBERG_CATALOG_PROPS` changes.
- Tables (format v2, Parquet), partitioned by date:
  - `silver.station_observations`
  - `silver.stations`
  - `gold.station_features`
  - `gold.predictions`
- Iceberg commits on each checkpoint (`ICEBERG_COMMIT_INTERVAL`: 1 min locally, 5 min on AWS to avoid many tiny files).
- `silver.stations` is fed from `station.stations.silver` (validated), not from the raw information topic.
- Kafka topics are the backbone; this job only persists them. Kafka sources use explicit columns, without the partition column.

## 5. Features: `features/station_features.py`

- **Step-function semantics:** the dock count at time x is the last observation at or before x (`value_as_of`). This is correct both for change-only live Silver and for the 12-minute history archive, so one model can pretrain on history and serve on live data. It also avoids leakage, because only data at or before t is used.
- **Features** (`MODEL_FEATURES`, in model order):
  - current docks, vehicles and capacity
  - `occupancy_ratio`, `docks_ratio` (None when capacity is missing or 0)
  - `docks_lag_15m`, `docks_lag_30m`, `delta_docks_*`
  - time-weighted `mean/min/max/std_docks_60m` (`window_stats`)
  - local time features from the system's IANA timezone: `local_hour`, `local_day_of_week`, `is_weekend`, `sin_hour`, `cos_hour`
- **`update(history, obs, tz)`:** one streaming step. It returns `None` for out-of-order input and prunes history to the window plus the one point that defines the value at the window start.
- **Version:** `FEATURE_VERSION = station_features_v1`. Change it whenever the math changes; the worker refuses a model trained on another version.

## 6. ML: `ml/`

- **`history.py`:** imports monthly Parquet files from the bike-sharing-history archive (Lyon/JCDecaux, ~12-minute snapshots) **unchanged into Bronze** under `bronze/external/...`, then `normalize()`s them to the Silver observation shape.
  - The station ID is the number prefix of the JCDecaux name (`"1024 - ROUVILLE"` → `1024`), which equals the live GBFS `station_id`. 458 of the 465 stations match.
  - `status == OPEN` fills in the operational flags.
- **Idempotency:** `build_dataset` stores an `input_fingerprint` (hash of the history files' key, size and ETag, `FEATURE_VERSION`, horizon, window and label tolerance) as an Iceberg table property and skips the rebuild when it is unchanged. `train` skips when a model in S3 already has the table's snapshot id (plus horizon and feature version). `retrain_monthly.sh` holds a lock (`/tmp/gbfs-retrain.lock`, with stale-lock cleanup) and restarts the worker only if `models/production.json` changed. `RETRAIN_FORCE=1` overrides both skips.
- **Monthly routine:** `scripts/retrain_monthly.sh` runs `history` → `build_dataset` → `train` over `HISTORY_START:latest`. `latest` is the last completed calendar month. `import_months` skips existing files and, on HTTP 404 (not published yet), skips with a message. `load_observations` only reads months present in Bronze.
- **`labels.py`:**
  - `add_labels()`: the label is the dock count **as of t + horizon** (`merge_asof` backward per station) == 0.
  - A label is valid only if the system was observed near t + horizon (`system_observed_near`, ±`LABEL_EVIDENCE_TOLERANCE_MINUTES`), so a collection gap cannot carry a stale value forward.
  - A label is also valid only if the station is operational at both t and t + horizon. "Returns disabled" is never a full label.
  - `feature_window_covered()`: drops rows whose 60-minute look-back spans a collection gap. The archive is sparse in Apr–Aug 2026, which made lags hours stale.
- **`build_dataset.py`:** replays every station's observations through `update()` (one process per station group), joins labels, keeps valid and covered rows, and **overwrites** Iceberg `gold.training_dataset`. It prints the snapshot ID. Sources: `--source history` (pretraining) or `--source silver` (own data).
- **`train.py`:**
  - **Split:** chronological by row count, 80 / 10 / 10, never shuffled.
  - **Candidates:** a persistence baseline ("full stays full"), Logistic Regression (imputer and scaler fitted on train only, balanced class weights), and XGBoost.
  - **Early stopping:** XGBoost stops on validation **logloss**. Stopping on PR-AUC halted at 6 trees and gave badly under-confident probabilities.
  - **Metrics:** PR-AUC, ROC-AUC, precision, recall, F1, confusion matrix, Brier score, calibration bins, and the **not-full-now** subset (the case riders need).
  - **Threshold:** best-F1 on validation, then applied to test unchanged.
  - **Outputs:** writes `models/<version>/model.json` + `metadata.json`. The metadata records the version, training window, `training_dataset_snapshot_id`, feature version, hyperparameters, metrics, git commit and creation time.
  - **Promotion:** updates `models/production.json` **only if** XGBoost beats Logistic Regression on validation PR-AUC and reaches at least `MIN_PR_AUC`.
- **`report.py`:** called at the end of `train.py`. Appends the run to `model_output/runs.csv` and writes the loss, PR, ROC and calibration plots and `history.png`. XGBoost also evaluates a 200k-row train sample each round, only so the loss curve can show train vs validation. Early stopping still watches the validation set. `MODEL_OUTPUT_DIR` changes the folder.
- **`lakehouse.py`:** PyIceberg catalog. REST plus the local S3 store by default; `ICEBERG_CATALOG_TYPE=glue` on AWS.

## 7. Serving: `serving/`

- **`worker.py`:**
  - Waits for `models/production.json`, then checks that its `feature_version` and horizon match the running config.
  - Consumes feature batches (Avro), builds `MODEL_FEATURES` vectors (None → NaN, which XGBoost handles natively), and predicts.
  - Produces `PredictionV1` to `station.predictions` (and from there into `gold.predictions` via Job C).
  - **Online store (`OnlineStore`):** writes DynamoDB `station_latest` (one item per `station_key`) **only when a rider would see a change**: dock count changed, probability moved by at least `ONLINE_MIN_PROBABILITY_CHANGE`, or operational status flipped. Predictions older than `ONLINE_MAX_AGE_MINUTES` (replays) go to Kafka and Gold only. This keeps DynamoDB cost negligible.
  - `is_operational`: installed, renting, returning and not stale. Otherwise the probability is not meaningful and the API shows `UNAVAILABLE`.
- **`api.py`:** one handler for Lambda Function URLs plus a local `http.server` wrapper.
  - `GET /` serves `map.html`.
  - `GET /stations` merges the latest Bronze `station_information` (cached for 1 h) with a DynamoDB scan. Stations without a usable location (the feed has a nameless placeholder at lat/lon 0,0) are dropped (`usable_location`), otherwise the map bounds covered the whole world.
  - `GET /predictions/{system_id}/{station_id}` returns one station.
  - Risk labels (`LOW` / `MEDIUM` / `HIGH` / `UNAVAILABLE` / `UNKNOWN`) are a **business rule** applied here with configurable thresholds, not part of the model.
- **`map.html`:** Leaflet with OSM France tiles (no API key; tile.openstreetmap.org is blocked on some networks). Stations are colored by risk.
  - "From" and "Destination" each have their own **Set** button. Type an address (geocoded with the French national address API, falling back to Photon; results farther than 25 km from the stations are rejected) or click the map: a click fills the field you last used, then moves on to Destination. The route is drawn once both are set.
  - The bike route comes from OSRM (`routing.openstreetmap.de`). The page lists the 4 stations nearest the destination, tagged CLOSEST and LOWEST RISK. The lowest-risk one is selected by default. **Click a card, or a station on the map, to select another one**: the route, the ETA and the highlight move to it (a dashed line is the short walk from that dock to the destination). The rider's pick is kept across the 60-second refresh and is reset when the destination changes. Routes are cached per start and station.
  - The horizon stays fixed at 20 minutes (MVP rule); the ride ETA is shown for context only.

## 8. Infrastructure

- **`docker-compose.yml`:** the full local stack.
  - Init jobs: `s3-init` creates the bucket, `kafka-init` creates topics with 3 partitions, `dynamodb-init` creates the table, and `flink-submit` submits the jobs.
  - `catalog-db` (Postgres 16) stores the Iceberg catalog; `iceberg-rest` is built from `iceberg-rest/Dockerfile` (the stock fixture image plus the Postgres JDBC driver). The fixture's default SQLite catalog failed with `SQLITE_BUSY` when Job C committed to several tables at once, which kept Job C in a restart loop.
  - SeaweedFS also serves a file browser on `127.0.0.1:8888` (`/buckets/lakehouse/` shows Bronze, `warehouse/` and `models/`). It has no authentication, so it is bound to localhost and must not be exposed on AWS. The S3 API on port 9000 needs the `local`/`local` credentials.
  - SeaweedFS replaces MinIO, whose images are no longer public. DynamoDB Local keeps a single code path for the online store.
- **`infra/base/main.tf`** (always on):
  - S3 bucket (public access blocked; Bronze moves to Infrequent Access after 30 days) and Glue databases `bronze/silver/gold`.
  - DynamoDB on-demand table.
  - Collector Lambda (arm64) driven by 2 EventBridge schedules.
  - API Lambda with a public Function URL (read-only).
  - Least-privilege IAM, 7-day log retention, an alarm on collector errors → SNS email, and an 80% budget alert.
- **`infra/session/main.tf`** (ephemeral):
  - An AL2023 arm64 EC2 in the default VPC's public subnet (no NAT) with **no inbound rules**; shell access is through SSM.
  - IMDS hop limit 2, so containers can use the instance-profile credentials.
  - User data installs Docker, pulls `deploy/repo.tar.gz` from S3, writes `config/aws.env` (Glue catalog, real S3 and DynamoDB, empty static keys), and starts the streaming services with `docker-compose.aws.yml`.
  - It runs `shutdown -h +120` with terminate-on-shutdown, as a guard against forgetting to turn it off.

## Defaults

- Code defaults for `GBFS_URL`, `SYSTEM_ID`, `CITY_ID`, `COUNTRY`, `TIMEZONE` in `collector/collector.py` and `check_gbfs.py` are Lyon (Vélo'v), so a missing env var can no longer silently collect another city.

## Known limits (`ponytail` notes)

- **Flink restarts:** Job B keeps its state only within the running job. Restarting Flink without a savepoint loses station history, so use `scripts/reset_stream.sh` (AWS sessions always start fresh, so they are unaffected). Add savepoints before running long-lived jobs.
- **Builds:** the session box builds images at boot (~5–8 min, mostly PyFlink). Push the images to ECR if startup time matters.
- **One system per deployment:** env vars select a single system. CLAUDE.md §28's `systems:` list is the upgrade path for multi-city.
- **Labels:** with ~12-minute archive spacing, a label is the as-of value up to 12 minutes before t + 20 min. Our own 1-minute Silver data, used in retraining, makes this exact.
