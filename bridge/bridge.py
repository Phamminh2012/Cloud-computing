"""bronze-bridge: replay Bronze GBFS snapshots (S3) into Kafka as one raw event per station.

Bronze is the commit point; this process can stop for weeks and catch up later.
Progress is checkpointed in S3 (at-least-once; Flink Job A deduplicates).

Run: python -m bridge.bridge            (tails forever)
     python -m bridge.bridge --until-caught-up
"""
import argparse
import gzip
import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone

from collector.collector import BRONZE_BUCKET, BRONZE_PREFIX, SYSTEM_ID, last_updated_epoch, s3_client

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_RAW_STATUS = os.environ.get("TOPIC_RAW_STATUS", "gbfs.raw.station-status")
TOPIC_RAW_INFO = os.environ.get("TOPIC_RAW_INFO", "gbfs.raw.station-information")
DEFAULT_LOOKBACK_HOURS = float(os.environ.get("BRIDGE_DEFAULT_LOOKBACK_HOURS", "2"))
POLL_SECONDS = int(os.environ.get("BRIDGE_POLL_SECONDS", "15"))
CHECKPOINT_KEY = f"bridge/checkpoint/{SYSTEM_ID}.json"

log = logging.getLogger("bridge")


def log_event(message: str, **fields) -> None:
    log.info(json.dumps({"component": "bronze_bridge", "system_id": SYSTEM_ID, "message": message, **fields}))


def to_utc_iso(value) -> str | None:
    """GBFS v1/v2 POSIX seconds or v3 RFC 3339 -> 'YYYY-MM-DDTHH:MM:SSZ'. Unparseable values pass through for Flink to reject."""
    try:
        if isinstance(value, str):
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        else:
            dt = datetime.fromtimestamp(int(value), tz=timezone.utc)
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except (TypeError, ValueError, OverflowError):
        return value


def to_bool(value):
    """GBFS v1.x sends 0/1 for booleans. Anything else passes through for validation."""
    return bool(value) if value in (0, 1) and not isinstance(value, float) else value


def first_present(row: dict, *names):
    return next((row[n] for n in names if n in row), None)


def normalize_status(envelope: dict, capacities: dict) -> list:
    """One raw station event per station in a station_status snapshot. Field renames only, no business rules."""
    payload = envelope["payload"]
    return [{
        "system_id": envelope["system_id"],
        "city_id": envelope["city_id"],
        "country": envelope.get("country"),
        "timezone": envelope.get("timezone"),
        "station_id": None if st.get("station_id") is None else str(st["station_id"]),
        "event_time_utc": to_utc_iso(st.get("last_reported")),
        "num_vehicles_available": first_present(st, "num_vehicles_available", "num_bikes_available"),
        "num_docks_available": st.get("num_docks_available"),
        "num_vehicles_disabled": first_present(st, "num_vehicles_disabled", "num_bikes_disabled"),
        "num_docks_disabled": st.get("num_docks_disabled"),
        "capacity": capacities.get(str(st.get("station_id"))),
        "is_renting": to_bool(st.get("is_renting")),
        "is_returning": to_bool(st.get("is_returning")),
        "is_installed": to_bool(st.get("is_installed")),
        "source_last_updated": to_utc_iso(last_updated_epoch(payload)),
        "ingested_at": envelope["ingested_at"],
    } for st in payload["data"]["stations"]]


def station_name(name):
    """v3 names are [{"text", "language"}]; v1/v2 are plain strings."""
    return name[0]["text"] if isinstance(name, list) and name else name


def normalize_information(envelope: dict) -> list:
    return [{
        "system_id": envelope["system_id"],
        "city_id": envelope["city_id"],
        "country": envelope.get("country"),
        "timezone": envelope.get("timezone"),
        "station_id": str(st["station_id"]),
        "name": station_name(st.get("name")),
        "lat": st.get("lat"),
        "lon": st.get("lon"),
        "capacity": st.get("capacity"),
        "ingested_at": envelope["ingested_at"],
    } for st in envelope["payload"]["data"]["stations"]]


def feed_prefix(feed: str) -> str:
    return f"{BRONZE_PREFIX}/{feed}/system_id={SYSTEM_ID}/"


def key_for_time(feed: str, when: datetime) -> str:
    return f"{feed_prefix(feed)}dt={when:%Y-%m-%d}/hour={when:%H}/{when:%Y%m%dT%H%M%S%fZ}"


def list_keys(s3, feed: str, start_after: str) -> list:
    keys, token = [], None
    while True:
        kw = {"Bucket": BRONZE_BUCKET, "Prefix": feed_prefix(feed), "StartAfter": start_after}
        if token:
            kw["ContinuationToken"] = token
        page = s3.list_objects_v2(**kw)
        keys += [o["Key"] for o in page.get("Contents", [])]
        if not page.get("IsTruncated"):
            return keys
        token = page["NextContinuationToken"]


def read_envelope(s3, key: str) -> dict:
    return json.loads(gzip.decompress(s3.get_object(Bucket=BRONZE_BUCKET, Key=key)["Body"].read()))


def load_checkpoint(s3) -> str:
    try:
        return json.loads(s3.get_object(Bucket=BRONZE_BUCKET, Key=CHECKPOINT_KEY)["Body"].read())["last_status_key"]
    except s3.exceptions.NoSuchKey:
        since = datetime.now(timezone.utc) - timedelta(hours=DEFAULT_LOOKBACK_HOURS)
        return key_for_time("station_status", since)


def save_checkpoint(s3, key: str) -> None:
    s3.put_object(Bucket=BRONZE_BUCKET, Key=CHECKPOINT_KEY, Body=json.dumps({"last_status_key": key}).encode())


def snapshot_time(key: str) -> str:
    return key.rsplit("/", 1)[-1].split(".")[0]


def latest_capacities(s3, before_status_key: str, producer) -> tuple:
    """(capacity map, key) from the newest station_information snapshot at or before the status position."""
    info_keys = [k for k in list_keys(s3, "station_information", "")
                 if snapshot_time(k) <= snapshot_time(before_status_key)]
    if not info_keys:
        return {}, ""
    return publish_information(s3, info_keys[-1], producer), info_keys[-1]


def publish_information(s3, key: str, producer) -> dict:
    rows = normalize_information(read_envelope(s3, key))
    for row in rows:
        producer.produce(TOPIC_RAW_INFO, key=f"{row['system_id']}:{row['station_id']}", value=json.dumps(row))
    return {r["station_id"]: r["capacity"] for r in rows}


class Sender:
    """Producer wrapper that records delivery failures so a checkpoint is never saved past an undelivered message."""

    def __init__(self, producer):
        self.producer, self.errors = producer, []

    def produce(self, topic, key, value) -> None:
        while True:
            try:
                self.producer.produce(topic, key=key, value=value, on_delivery=self._on_delivery)
                break
            except BufferError:  # local queue full: serve delivery callbacks, then retry
                self.producer.poll(1)
        self.producer.poll(0)

    def _on_delivery(self, err, _msg) -> None:
        if err:
            self.errors.append(str(err))

    def flush_or_raise(self) -> None:
        if self.producer.flush(60) or self.errors:
            raise RuntimeError(f"Kafka delivery failed, checkpoint not advanced: {self.errors[:3] or 'flush timeout'}")


def run(until_caught_up: bool) -> None:
    from confluent_kafka import Producer

    s3 = s3_client()
    producer = Sender(Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "linger.ms": 50, "enable.idempotence": True}))
    position = load_checkpoint(s3)
    capacities, info_position = latest_capacities(s3, position, producer)
    log_event("bridge started", position=position, stations_with_capacity=len(capacities))

    while True:
        status_keys = list_keys(s3, "station_status", position)
        info_keys = list_keys(s3, "station_information", info_position)
        # Merge both feeds in snapshot-time order so capacity is current for each status snapshot.
        for key in sorted(status_keys + info_keys, key=snapshot_time):
            if "/station_information/" in key:
                capacities = publish_information(s3, key, producer)
                info_position = key
                continue
            rows = normalize_status(read_envelope(s3, key), capacities)
            for row in rows:
                producer.produce(TOPIC_RAW_STATUS, key=f"{row['system_id']}:{row['station_id']}", value=json.dumps(row))
            producer.flush_or_raise()
            save_checkpoint(s3, key)
            position = key
            log_event("snapshot published", key=key, stations=len(rows))
        producer.flush_or_raise()
        if until_caught_up and not status_keys:
            log_event("caught up", position=position)
            return
        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("--until-caught-up", action="store_true", help="exit once no new Bronze snapshots remain")
    run(parser.parse_args().until_caught_up)
