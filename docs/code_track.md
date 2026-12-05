# Code Track

How each part works, in data-flow order. How to run is in [README.md](../README.md).

```
collector/ ─► S3 Bronze ─► processor/ (validate → features → XGBoost) ─► DynamoDB ─► serving/api + map
                                         ▲
                          features/ (shared feature math) ◄── ml/ (offline training)
```

## Folder map

| Path | Role |
|---|---|
| `collector/` | Polls GBFS, writes raw snapshots to Bronze. Lambda handler + local loop. |
| `processor/` | S3-triggered Lambda: validates Bronze snapshots, computes features, scores with XGBoost, writes DynamoDB. `normalize.py` = pure field renames + Bronze key helpers. |
| `features/` | Pure feature logic shared by the processor (online) and training (offline). |
| `ml/` | History import, labels, `gold.training_dataset` builder, training/evaluation/promotion. |
| `serving/` | API Lambda and map page. |
| `iceberg-rest/` | Local Iceberg REST catalog for offline training (fixture image + Postgres driver). |
| `config/` | Container env (`local.env`), SeaweedFS S3 identities. |
| `infra/base` | All of AWS: S3, Glue DBs, DynamoDB, collector + processor + API Lambdas, scheduler, S3 trigger, DLQ, alarms, budget. |
| `scripts/` | `package.sh` (deploy zips), `retrain_monthly.sh`. |
| `scripts/check_gbfs.py` | Feed health check: prints every field of each feed, flags missing fields / staleness. |
| `docker-compose.yml` | Local stack. |

---

## 1. Collector: `collector/collector.py`

- `fetch(url)`: HTTP GET with 3 retries and exponential backoff.
- `feed_urls(discovery)`: reads `gbfs.json`. Handles v1/v2 (`data.<lang>.feeds`) and v3 (`data.feeds`).
- `validate()`: basic response check only (`last_updated` parses, `data.stations` is a list). Real validation happens in the processor.
- `last_updated_epoch()`: v1/v2 send POSIX seconds; v3 sends RFC 3339 strings.
- `envelope()`: wraps the **unchanged** payload with `system_id, country, city_id, timezone, feed, source_url, ingested_at`.
- `bronze_key()`: `bronze/gbfs/<feed>/system_id=<id>/dt=YYYY-MM-DD/hour=HH/<ingested_at>.json.gz`, all in UTC. Keys sort by time, which the processor relies on when it lists new snapshots.
- `handler(event)`: Lambda entry; `event.feeds` selects `station_status` (every minute) or `station_information` (hourly).
- `main()`: local loop with the same cadence. Station information is retried until it succeeds.
- **Design decision:** the collector writes **Bronze only**. The processor is triggered by that write and can also replay from Bronze. The Lambda needs no VPC or NAT.

## 2. Processor: `processor/processor.py` (replaces Kafka, Flink Jobs A/B/C and the prediction worker)

- **Trigger:** S3 `ObjectCreated` on `bronze/gbfs/station_status/*.json.gz` invokes the Lambda (reserved concurrency 1, so snapshots are handled in order). The event only wakes it up: `run()` lists every Bronze key after `state.last_key` (max 20 per run), so a lost or duplicated event only delays an update. Failures retry twice, then land in an SQS DLQ plus a CloudWatch alarm.
- **`normalize.py`:** `normalize_status()` renames fields only (`num_bikes_*` → `num_vehicles_*`, 0/1 → boolean, `last_reported` → UTC). `latest_station_information()` supplies capacity. Bad values pass through for `validate()`.
- **`validate()` (was Job A):** first failing rule wins. `SCHEMA_*` = missing IDs, bad times, non-integer counts, bad flags. `SEMANTIC_*` = empty IDs, negative counts or capacity, event time more than `FUTURE_TOLERANCE_MINUTES` after ingestion. Rejected rows go to `quarantine/system_id=…/<snapshot>.jsonl.gz` (30-day expiry). `capacity_mismatch` is not computed any more (the model never used it). Dedup is gone: every valid station is scored at every snapshot.
- **`score_snapshot()` (was Job B):** each station is scored at the snapshot time with its last known value, via `features.station_features.update()`. This is the same step-function logic as training, so there are no heartbeat timers. `is_stale` = `last_reported` older than `STALE_AFTER_MINUTES`.
- **State:** `state/processor/<system>.json.gz` holds `{last_key, histories, published}`: per-station `[epoch, docks]` history (~60 min), and the last published `[docks, probability, operational]` per station. One GET and one PUT per run. A crash before `save_state` re-processes the same snapshots, and the history guard (`update()` returns None for a non-newer time) makes that safe.
- **Model:** `get_model()` loads `models/production.json` + `model.json` once per container and re-checks the pointer every 5 minutes. A model with another `feature_version` or horizon is refused.
- **Online store:** `write_online()` writes DynamoDB `station_latest` only when a rider would see a change (docks, probability moved by `ONLINE_MIN_PROBABILITY_CHANGE`, or operational status). Snapshots older than `ONLINE_MAX_AGE_MINUTES` (warm-up or replay) update state but not DynamoDB.
- **Local:** `python -m processor.processor` loops every 15 s over new Bronze keys (`--once` drains and exits).
- **Packaging:** `scripts/package.sh` builds `dist/processor.zip` with `xgboost-cpu` + `numpy` for arm64 (~214 MB unzipped, limit 250). If it ever outgrows that, move to a Lambda container image.

## 3. Features: `features/station_features.py`

- **Step-function semantics:** the dock count at time x is the last observation at or before x (`value_as_of`). This is correct both for change-only live Silver and for the 12-minute history archive, so one model can pretrain on history and serve on live data. It also avoids leakage, because only data at or before t is used.
- **Features** (`MODEL_FEATURES`, in model order):
  - current docks, vehicles and capacity
  - `occupancy_ratio`, `docks_ratio` (None when capacity is missing or 0)
  - `docks_lag_15m`, `docks_lag_30m`, `delta_docks_*`
  - time-weighted `mean/min/max/std_docks_60m` (`window_stats`)
  - local time features from the system's IANA timezone: `local_hour`, `local_day_of_week`, `is_weekend`, `sin_hour`, `cos_hour`
- **`update(history, obs, tz)`:** one streaming step. It returns `None` for out-of-order input and prunes history to the window plus the one point that defines the value at the window start.
- **Version:** `FEATURE_VERSION = station_features_v1`. Change it whenever the math changes; the processor refuses a model trained on another version.

## 4. ML: `ml/`

- **`history.py`:** imports monthly Parquet files from the bike-sharing-history archive (Lyon/JCDecaux, ~12-minute snapshots) **unchanged into Bronze** under `bronze/external/...`, then `normalize()`s them to the Silver observation shape.
  - The station ID is the number prefix of the JCDecaux name (`"1024 - ROUVILLE"` → `1024`), which equals the live GBFS `station_id`. 458 of the 465 stations match.
  - `status == OPEN` fills in the operational flags.
- **Idempotency:** `build_dataset` stores an `input_fingerprint` (hash of the history files' key, size and ETag, `FEATURE_VERSION`, horizon, window and label tolerance) as an Iceberg table property and skips the rebuild when it is unchanged. `train` skips when a model in S3 already has the table's snapshot id (plus horizon and feature version). `retrain_monthly.sh` holds a lock (`/tmp/gbfs-retrain.lock`, with stale-lock cleanup) and never restarts anything (the processor re-reads `models/production.json` itself). `RETRAIN_FORCE=1` overrides both skips.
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

## 5. Serving: `serving/`

- The prediction worker is gone; scoring lives in `processor/processor.py` (section 2). `is_operational`: installed, renting, returning and not stale. Otherwise the probability is not meaningful and the API shows `UNAVAILABLE`.
- **`api.py`:** one handler for Lambda Function URLs plus a local `http.server` wrapper.
  - `GET /` serves `map.html`.
  - `GET /stations` merges the latest Bronze `station_information` (cached for 1 h) with a DynamoDB scan. Stations without a usable location (the feed has a nameless placeholder at lat/lon 0,0) are dropped (`usable_location`), otherwise the map bounds covered the whole world.
  - `GET /predictions/{system_id}/{station_id}` returns one station.
  - Risk labels (`LOW` / `MEDIUM` / `HIGH` / `UNAVAILABLE` / `UNKNOWN`) are a **business rule** applied here with configurable thresholds, not part of the model.
- **`map.html`:** Leaflet with OSM France tiles (no API key; tile.openstreetmap.org is blocked on some networks). Stations are colored by risk.
  - "From" and "Destination" each have their own **Set** button. Type an address (geocoded with the French national address API, falling back to Photon; results farther than 25 km from the stations are rejected) or click the map: a click fills the field you last used, then moves on to Destination. The route is drawn once both are set.
  - The bike route comes from OSRM (`routing.openstreetmap.de`). The page lists the 4 stations nearest the destination, tagged CLOSEST and LOWEST RISK. The lowest-risk one is selected by default. **Click a card, or a station on the map, to select another one**: the route, the ETA and the highlight move to it (a dashed line is the short walk from that dock to the destination). The rider's pick is kept across the 60-second refresh and is reset when the destination changes. Routes are cached per start and station.
  - The horizon stays fixed at 20 minutes (MVP rule); the ride ETA is shown for context only.

## 6. Infrastructure

- **`docker-compose.yml`:** local stack: SeaweedFS (S3), `catalog-db` + `iceberg-rest` (offline training only), DynamoDB Local, `collector`, `processor`, `api`. Init jobs create the bucket and the table. SeaweedFS also serves a no-auth file browser on `127.0.0.1:8888`; never expose it.
- **`infra/base/main.tf`** (the only stack):
  - S3 bucket (public access blocked; Bronze to Infrequent Access after 30 days, quarantine expires after 30), Glue databases (offline training), DynamoDB on-demand.
  - Collector Lambda driven by 2 EventBridge schedules (`collect_enabled=false` pauses them).
  - Processor Lambda (512 MB, 120 s, concurrency 1) triggered by S3, with an SQS DLQ.
  - API Lambda with a public read-only Function URL.
  - Least-privilege IAM per function, 7-day log retention, alarms on collector and processor errors → SNS email, 80% budget alert.
  - No VPC, NAT, EC2 or API Gateway. Idle cost is S3 requests plus a few cents of DynamoDB and logs.

## Defaults

- Code defaults for `GBFS_URL`, `SYSTEM_ID`, `CITY_ID`, `COUNTRY`, `TIMEZONE` in `collector/collector.py` and `scripts/check_gbfs.py` are Lyon (Vélo'v), so a missing env var can no longer silently collect another city.

## Known limits (`ponytail` notes)

- **One processor at a time:** concurrency 1 plus one state object. At ~466 stations this is far below any limit; many cities would need one state object per system or a per-station store.
- **Gaps:** after an outage the history still holds the last value from before it (step function), so the first scores after a gap use stale lags. Warm-up lookback is `PROCESSOR_LOOKBACK_MINUTES`.
- **One system per deployment:** env vars select a single system.
- **Offline training still needs Docker** (Iceberg REST + Postgres + SeaweedFS). `ml.build_dataset --source silver` reads a `silver.station_observations` table that nothing writes any more; retrain from history or point it at Bronze before using it.
- **Labels:** with ~12-minute archive spacing, a label is the as-of value up to 12 minutes before t + 20 min.
