"""External station-status history for pretraining (MaxHalford/bike-sharing-history monthly Parquet exports).

The archive is ~12-minute snapshots of the operator API (JCDecaux for Lyon), not our own GBFS stream.
Files are copied unchanged into Bronze (bronze/external/...) for reproducibility, then normalized
into the same observation shape as Silver so the shared feature/label code applies.

Run: python -m ml.history --months 2025-10:2026-09     (imports into Bronze)
     python -m ml.history --months 2025-09:latest       (up to the last completed month; a month is published after it ends)
"""
import argparse
import hashlib
import io
import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timezone

import pandas as pd

from collector.collector import BRONZE_BUCKET, SYSTEM_ID, TIMEZONE, s3_client
from ml.config import CONFIG_PATH

HISTORY_URL = os.environ.get(
    "HISTORY_URL", "https://storage.googleapis.com/bike-sharing-history/{city}/{provider}/{year}/{month}.parquet")
HISTORY_CITY = os.environ.get("HISTORY_CITY", "lyon")
HISTORY_PROVIDER = os.environ.get("HISTORY_PROVIDER", "jcdecaux")
# Expected sha256 per month ("lyon/jcdecaux/2025/Sep"): the archive can republish a month with other bytes.
SHA256_PATH = CONFIG_PATH.parent / "history_sha256.json"
MONTH_NAMES = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


def month_range(spec: str, today: datetime = None) -> list:
    """'2025-10:2026-09' -> [(2025, 10), ..., (2026, 9)]. The end may be 'latest' = the last completed month."""
    start_text, end_text = spec.split(":")
    start = tuple(map(int, start_text.split("-")))
    if end_text == "latest":
        today = today or datetime.now(timezone.utc)
        end = (today.year, today.month - 1) if today.month > 1 else (today.year - 1, 12)
    else:
        end = tuple(map(int, end_text.split("-")))
    months, (y, m) = [], start
    while (y, m) <= end:
        months.append((y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return months


def bronze_key(year: int, month: int) -> str:
    return f"bronze/external/bike-sharing-history/{HISTORY_CITY}/{HISTORY_PROVIDER}/{year}/{MONTH_NAMES[month - 1]}.parquet"


def month_id(year: int, month: int) -> str:
    return f"{HISTORY_CITY}/{HISTORY_PROVIDER}/{year}/{MONTH_NAMES[month - 1]}"


def check_sha256(year: int, month: int, body: bytes) -> None:
    """Fail if a pinned month's bytes changed (HISTORY_ALLOW_CHANGED=1 turns that into a warning). Unpinned months pass."""
    digest = hashlib.sha256(body).hexdigest()
    expected = json.loads(SHA256_PATH.read_text()).get(month_id(year, month))
    if expected is None or expected == digest:
        print(f"sha256 {month_id(year, month)} {digest}{' (pinned)' if expected else ''}")
        return
    message = (f"{month_id(year, month)}: sha256 {digest} != pinned {expected} in {SHA256_PATH.name}. "
               "The archive republished this month, so a model trained on it will not match the published one.")
    if os.environ.get("HISTORY_ALLOW_CHANGED") != "1":
        raise SystemExit(message + " HISTORY_ALLOW_CHANGED=1 continues anyway.")
    print("WARNING: " + message)


def existing_keys(s3) -> set:
    return {o["Key"] for o in s3.list_objects_v2(
        Bucket=BRONZE_BUCKET, Prefix=f"bronze/external/bike-sharing-history/{HISTORY_CITY}/").get("Contents", [])}


def month_files(months: list, s3) -> list:
    """(key, size, etag) of the history files present in Bronze: changes if a month is added or replaced."""
    wanted = {bronze_key(y, m) for y, m in months}
    listing = s3.list_objects_v2(Bucket=BRONZE_BUCKET, Prefix=f"bronze/external/bike-sharing-history/{HISTORY_CITY}/")
    return sorted((o["Key"], o["Size"], o["ETag"]) for o in listing.get("Contents", []) if o["Key"] in wanted)


def import_months(months: list, s3) -> None:
    existing = existing_keys(s3)
    for year, month in months:
        key = bronze_key(year, month)
        if key in existing:
            continue
        url = HISTORY_URL.format(city=HISTORY_CITY, provider=HISTORY_PROVIDER, year=year, month=MONTH_NAMES[month - 1])
        try:
            with urllib.request.urlopen(url, timeout=120) as resp:
                body = resp.read()
        except urllib.error.HTTPError as err:
            if err.code != 404:
                raise
            print(f"not published yet, skipped: {url}")  # the archive publishes a month after it ends
            continue
        check_sha256(year, month, body)
        s3.put_object(Bucket=BRONZE_BUCKET, Key=key, Body=body)
        print(f"imported {url} -> s3://{BRONZE_BUCKET}/{key}")


def normalize(raw: pd.DataFrame) -> pd.DataFrame:
    """Archive rows -> observation rows (same columns the feature/label code reads from Silver)."""
    station_id = raw["name"].str.split(" - ").str[0]  # JCDecaux names are "<number> - <NAME>"; number == GBFS station_id
    is_open = raw["status"].eq("OPEN")
    df = pd.DataFrame({
        "system_id": SYSTEM_ID,
        "station_id": station_id,
        "station_key": SYSTEM_ID + ":" + station_id,
        "timezone": TIMEZONE,
        "event_time_utc": pd.to_datetime(raw["committed_at_utc"], utc=True),
        "num_docks_available": raw["num_docks_available"],
        "num_vehicles_available": raw["num_bikes_available"],
        "capacity": raw["capacity"],
        "is_installed": raw["is_installed"].fillna(is_open),
        "is_renting": raw["is_renting"].fillna(is_open),
        "is_returning": raw["is_returning"].fillna(is_open),
        "is_stale": False,
    })
    df = df[station_id.str.fullmatch(r"\d+") & df["num_docks_available"].notna() & df["num_vehicles_available"].notna()]
    return df.astype({"num_docks_available": int, "num_vehicles_available": int, "is_installed": bool,
                      "is_renting": bool, "is_returning": bool}) \
             .drop_duplicates(["station_key", "event_time_utc"]).reset_index(drop=True)


def load_observations(months: list, s3) -> pd.DataFrame:
    available = existing_keys(s3)
    months = [(y, m) for y, m in months if bronze_key(y, m) in available]
    if not months:
        raise SystemExit("no history months in Bronze: run python -m ml.history first")
    print(f"history months: {months[0]} .. {months[-1]} ({len(months)})")
    frames = []
    for y, m in months:
        body = s3.get_object(Bucket=BRONZE_BUCKET, Key=bronze_key(y, m))["Body"].read()
        check_sha256(y, m, body)  # also catches a Bronze copy imported before the pin
        frames.append(pd.read_parquet(io.BytesIO(body)))
    return normalize(pd.concat(frames, ignore_index=True))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--months", required=True, help="YYYY-MM:YYYY-MM")
    import_months(month_range(parser.parse_args().months), s3_client())
