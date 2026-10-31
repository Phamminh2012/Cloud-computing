"""Pure helpers for Bronze GBFS snapshots: field normalization (renames only) and S3 key listing.

Bad values pass through unchanged; processor.processor decides what is valid.
"""
import gzip
import json
from datetime import datetime, timedelta, timezone

from collector.collector import BRONZE_BUCKET, BRONZE_PREFIX, SYSTEM_ID, last_updated_epoch


def to_utc_iso(value) -> str | None:
    """GBFS v1/v2 POSIX seconds or v3 RFC 3339 -> 'YYYY-MM-DDTHH:MM:SSZ'. Unparseable values pass through for the processor to reject."""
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


def snapshot_time(key: str) -> str:
    return key.rsplit("/", 1)[-1].split(".")[0]


def latest_station_information(s3, days: int = 2) -> list:
    """Newest station_information snapshot in Bronze, normalized (reference data: location, capacity)."""
    since = datetime.now(timezone.utc) - timedelta(days=days)
    keys = list_keys(s3, "station_information", f"{feed_prefix('station_information')}dt={since:%Y-%m-%d}")
    return normalize_information(read_envelope(s3, keys[-1])) if keys else []
