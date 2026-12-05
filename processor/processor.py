"""Processor Lambda: Bronze station_status snapshots -> validate -> features -> XGBoost -> DynamoDB.

Replaces Kafka + Flink Jobs A/B + the prediction worker. S3 ObjectCreated on Bronze triggers it (reserved
concurrency 1, so snapshots are handled in order). It does not trust the event: it reads every Bronze snapshot
after the last one in its state, so a lost or duplicated event only delays an update. Replay = delete the state
object, or run `python -m processor.processor`.

State (s3://bucket/state/processor/<system>.json.gz): per-station dock history for features.station_features.update,
the last published value per station (write throttle), and the last processed Bronze key.
"""
import argparse
import gzip
import json
import logging
import math
import os
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from collector.collector import BRONZE_BUCKET, SYSTEM_ID, s3_client
from features.station_features import FEATURE_VERSION, MODEL_FEATURES, update
from processor.normalize import key_for_time, latest_station_information, list_keys, normalize_status, read_envelope

FORECAST_HORIZON_MINUTES = int(os.environ.get("FORECAST_HORIZON_MINUTES", "20"))
MODEL_POINTER_KEY = os.environ.get("MODEL_POINTER_KEY", "models/production.json")
ONLINE_TABLE = os.environ.get("ONLINE_TABLE", "station_latest")
DYNAMODB_ENDPOINT_URL = os.environ.get("DYNAMODB_ENDPOINT_URL") or None
STATE_KEY = f"state/processor/{SYSTEM_ID}.json.gz"
STALE_AFTER_MINUTES = int(os.environ.get("STALE_AFTER_MINUTES", "4320"))  # last_reported only moves on change
FUTURE_TOLERANCE_MINUTES = int(os.environ.get("FUTURE_TOLERANCE_MINUTES", "10"))
LOOKBACK_MINUTES = int(os.environ.get("PROCESSOR_LOOKBACK_MINUTES", "60"))  # warm-up when there is no state
MAX_SNAPSHOTS_PER_RUN = int(os.environ.get("PROCESSOR_MAX_SNAPSHOTS", "20"))
MODEL_RECHECK_SECONDS = 300
ONLINE_MAX_AGE_MINUTES = int(os.environ.get("ONLINE_MAX_AGE_MINUTES", "30"))  # replayed snapshots skip DynamoDB
ONLINE_MIN_PROBABILITY_CHANGE = float(os.environ.get("ONLINE_MIN_PROBABILITY_CHANGE", "0.02"))

log = logging.getLogger("processor")
log.setLevel(logging.INFO)
_model = {"predict": None, "version": None, "checked": 0.0}


def log_event(message: str, **fields) -> None:
    log.info(json.dumps({"component": "processor", "system_id": SYSTEM_ID, "message": message, **fields}, default=str))


# ---------- validation (was Flink Job A) ----------
def parse_time(value):
    try:
        t = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (AttributeError, ValueError):
        return None
    return t if t.tzinfo else None


def is_int(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def validate(row: dict, ingested_at: datetime):
    """Error code of the first failed rule, else None. SCHEMA_* = structural, SEMANTIC_* = domain rules."""
    if any(row[k] is None for k in ("system_id", "city_id", "station_id", "country", "timezone")):
        return "SCHEMA_MISSING_ID"
    event = parse_time(row["event_time_utc"])
    if event is None:
        return "SCHEMA_INVALID_EVENT_TIME"
    if not is_int(row["num_docks_available"]):
        return "SCHEMA_INVALID_NUM_DOCKS_AVAILABLE"
    if not is_int(row["num_vehicles_available"]):
        return "SCHEMA_INVALID_NUM_VEHICLES_AVAILABLE"
    if not isinstance(row["is_renting"], bool) or not isinstance(row["is_returning"], bool):
        return "SCHEMA_INVALID_OPERATIONAL_FLAG"
    if not str(row["system_id"]).strip() or not str(row["station_id"]).strip():
        return "SEMANTIC_EMPTY_ID"
    if row["num_docks_available"] < 0:
        return "SEMANTIC_NEGATIVE_DOCKS"
    if row["num_vehicles_available"] < 0:
        return "SEMANTIC_NEGATIVE_VEHICLES"
    if is_int(row["capacity"]) and row["capacity"] < 0:
        return "SEMANTIC_NEGATIVE_CAPACITY"
    if event > ingested_at + timedelta(minutes=FUTURE_TOLERANCE_MINUTES):
        return "SEMANTIC_EVENT_TIME_IN_FUTURE"
    return None


# ---------- features + scoring (was Flink Job B + prediction worker) ----------
def is_operational(f: dict) -> bool:
    """A full-probability is only meaningful for a station that is open for normal use."""
    return f["is_installed"] is not False and f["is_renting"] and f["is_returning"] and not f["is_stale"]


def score_snapshot(envelope: dict, capacities: dict, histories: dict, predict, model_version: str):
    """-> (DynamoDB-ready predictions, rejected rows). Mutates `histories` (the stations' dock history).

    Every station is scored at the snapshot time with its last known value (the step-function semantics the
    features already use), so no Flink-style heartbeat is needed."""
    ingested_at = parse_time(envelope["ingested_at"])
    features, rejected = [], []
    for row in normalize_status(envelope, capacities):
        code = validate(row, ingested_at)
        if code:
            rejected.append({"error_code": code, "original_event": row})
            continue
        key = f"{row['system_id']}:{row['station_id']}"
        histories[key], f = update(histories.get(key, []), {**row, "event_time_utc": ingested_at}, row["timezone"])
        if f is None:  # snapshot not newer than the history (replayed key)
            continue
        f["station_key"] = key
        f["is_stale"] = parse_time(row["event_time_utc"]) < ingested_at - timedelta(minutes=STALE_AFTER_MINUTES)
        features.append(f)
    if not features:
        return [], rejected
    vectors = [[math.nan if f[n] is None else float(f[n]) for n in MODEL_FEATURES] for f in features]
    now = datetime.now(timezone.utc)
    return [{
        "station_key": f["station_key"], "system_id": f["system_id"], "station_id": f["station_id"],
        "prediction_time": ingested_at, "forecast_time": ingested_at + timedelta(minutes=FORECAST_HORIZON_MINUTES),
        "forecast_horizon_minutes": FORECAST_HORIZON_MINUTES,
        "current_docks_available": f["num_docks_available"],
        "current_vehicles_available": f["num_vehicles_available"], "capacity": f["capacity"],
        "full_probability": float(p), "is_operational": is_operational(f),
        "model_version": model_version, "feature_version": FEATURE_VERSION, "predicted_at": now,
    } for f, p in zip(features, predict(vectors))], rejected


# ---------- model registry ----------
def get_model(s3):
    """(predict_fn, version), loaded once per container; production.json is re-checked every few minutes."""
    if _model["predict"] and time.time() - _model["checked"] < MODEL_RECHECK_SECONDS:
        return _model["predict"], _model["version"]
    pointer = json.loads(s3.get_object(Bucket=BRONZE_BUCKET, Key=MODEL_POINTER_KEY)["Body"].read())
    _model["checked"] = time.time()
    if pointer["model_version"] != _model["version"]:
        if pointer["feature_version"] != FEATURE_VERSION or pointer["forecast_horizon_minutes"] != FORECAST_HORIZON_MINUTES:
            raise RuntimeError(f"model {pointer['model_version']} does not match feature/horizon config")
        import numpy as np
        import xgboost as xgb
        booster = xgb.Booster()
        booster.load_model(bytearray(s3.get_object(Bucket=BRONZE_BUCKET, Key=pointer["model_key"])["Body"].read()))
        _model["predict"] = lambda vectors: booster.predict(xgb.DMatrix(np.array(vectors), feature_names=MODEL_FEATURES))
        _model["version"] = pointer["model_version"]
        log_event("model loaded", model_version=_model["version"])
    return _model["predict"], _model["version"]


# ---------- state + output ----------
def load_state(s3) -> dict:
    """Saved position + histories, or an empty state on the first run.

    Without an unconditional s3:ListBucket, S3 answers AccessDenied (not NoSuchKey) for a missing object, so a
    failed read is only treated as "no state yet" after a listing confirms the object is really absent."""
    try:
        return json.loads(gzip.decompress(s3.get_object(Bucket=BRONZE_BUCKET, Key=STATE_KEY)["Body"].read()))
    except Exception as error:
        code = getattr(error, "response", {}).get("Error", {}).get("Code")
        missing = isinstance(error, s3.exceptions.NoSuchKey) or code in ("NoSuchKey", "AccessDenied")
        if not missing or s3.list_objects_v2(Bucket=BRONZE_BUCKET, Prefix=STATE_KEY).get("Contents"):
            raise
        return {"last_key": None, "histories": {}, "published": {}}


def save_state(s3, state: dict) -> None:
    s3.put_object(Bucket=BRONZE_BUCKET, Key=STATE_KEY, Body=gzip.compress(json.dumps(state).encode()))


def changed_for_riders(p: dict, published: dict, now: datetime) -> bool:
    """Write DynamoDB only when a rider would see a change: docks, bikes, probability or operational status."""
    if now - p["prediction_time"] > timedelta(minutes=ONLINE_MAX_AGE_MINUTES):
        return False
    last = published.get(p["station_key"])
    return (last is None or last[0] != p["current_docks_available"] or last[2] != p["is_operational"]
            or last[3:] != [p["current_vehicles_available"]]
            or abs(last[1] - p["full_probability"]) >= ONLINE_MIN_PROBABILITY_CHANGE)


def write_online(table, predictions: list, published: dict, now: datetime) -> int:
    changed = [p for p in predictions if changed_for_riders(p, published, now)]
    with table.batch_writer(overwrite_by_pkeys=["station_key"]) as batch:
        for p in changed:
            batch.put_item(Item={
                k: (v.isoformat().replace("+00:00", "Z") if isinstance(v, datetime)
                    else Decimal(str(round(v, 4))) if isinstance(v, float) else v)
                for k, v in p.items() if v is not None})
            published[p["station_key"]] = [p["current_docks_available"], p["full_probability"], p["is_operational"],
                                           p["current_vehicles_available"]]
    return len(changed)


def write_quarantine(s3, key: str, rejected: list) -> None:
    name = key.rsplit("/", 1)[-1].split(".")[0]
    body = "\n".join(json.dumps(r) for r in rejected).encode()
    s3.put_object(Bucket=BRONZE_BUCKET, Key=f"quarantine/system_id={SYSTEM_ID}/{name}.jsonl.gz", Body=gzip.compress(body))


def online_table():
    import boto3
    return boto3.resource("dynamodb", endpoint_url=DYNAMODB_ENDPOINT_URL).Table(ONLINE_TABLE)


def run(s3, table, model=None, now=None) -> int:
    """Process every Bronze snapshot after the saved position (at most MAX_SNAPSHOTS_PER_RUN). Returns the count."""
    now = now or datetime.now(timezone.utc)
    state = load_state(s3)
    start = state["last_key"] or key_for_time("station_status", now - timedelta(minutes=LOOKBACK_MINUTES))
    keys = list_keys(s3, "station_status", start)[:MAX_SNAPSHOTS_PER_RUN]
    if not keys:
        return 0
    capacities = {r["station_id"]: r["capacity"] for r in latest_station_information(s3)}
    predict, version = model or get_model(s3)
    for key in keys:
        predictions, rejected = score_snapshot(read_envelope(s3, key), capacities, state["histories"], predict, version)
        written = write_online(table, predictions, state["published"], now) if predictions else 0
        if rejected:
            write_quarantine(s3, key, rejected)
        state["last_key"] = key
        log_event("snapshot processed", key=key, scored=len(predictions), rejected=len(rejected), online_writes=written)
    save_state(s3, state)
    return len(keys)


def handler(event, context):
    """S3 ObjectCreated trigger. The event only wakes us up; position comes from state."""
    return {"snapshots": run(s3_client(), online_table())}


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(description="Local stand-in for the S3 trigger: tail Bronze and process new snapshots.")
    parser.add_argument("--once", action="store_true", help="process what is pending and exit")
    args = parser.parse_args()
    s3_, table_ = s3_client(), online_table()
    while True:
        n = run(s3_, table_)
        if args.once and n == 0:
            break
        time.sleep(0 if n == MAX_SNAPSHOTS_PER_RUN else 15)
