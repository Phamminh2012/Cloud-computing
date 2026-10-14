"""External station-status history for pretraining (MaxHalford/bike-sharing-history monthly Parquet exports).

The archive is ~12-minute snapshots of the operator API (JCDecaux for Lyon), not our own GBFS stream.
Files are copied unchanged into Bronze (bronze/external/...) for reproducibility, then normalized
into the same observation shape as Silver so the shared feature/label code applies.

Run: python -m ml.history --months 2025-10:2026-09     (imports into Bronze)
"""
import argparse
import io
import os
import urllib.request

import pandas as pd

from collector.collector import BRONZE_BUCKET, SYSTEM_ID, TIMEZONE, s3_client

HISTORY_URL = os.environ.get(
    "HISTORY_URL", "https://storage.googleapis.com/bike-sharing-history/{city}/{provider}/{year}/{month}.parquet")
HISTORY_CITY = os.environ.get("HISTORY_CITY", "lyon")
HISTORY_PROVIDER = os.environ.get("HISTORY_PROVIDER", "jcdecaux")
MONTH_NAMES = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


def month_range(spec: str) -> list:
    """'2025-10:2026-09' -> [(2025, 10), ..., (2026, 9)]"""
    start, end = (tuple(map(int, part.split("-"))) for part in spec.split(":"))
    months, (y, m) = [], start
    while (y, m) <= end:
        months.append((y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return months


def bronze_key(year: int, month: int) -> str:
    return f"bronze/external/bike-sharing-history/{HISTORY_CITY}/{HISTORY_PROVIDER}/{year}/{MONTH_NAMES[month - 1]}.parquet"


def import_months(months: list, s3) -> None:
    existing = {o["Key"] for o in s3.list_objects_v2(
        Bucket=BRONZE_BUCKET, Prefix=f"bronze/external/bike-sharing-history/{HISTORY_CITY}/").get("Contents", [])}
    for year, month in months:
        key = bronze_key(year, month)
        if key in existing:
            continue
        url = HISTORY_URL.format(city=HISTORY_CITY, provider=HISTORY_PROVIDER, year=year, month=MONTH_NAMES[month - 1])
        with urllib.request.urlopen(url, timeout=120) as resp:
            s3.put_object(Bucket=BRONZE_BUCKET, Key=key, Body=resp.read())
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
    frames = [pd.read_parquet(io.BytesIO(s3.get_object(Bucket=BRONZE_BUCKET, Key=bronze_key(y, m))["Body"].read()))
              for y, m in months]
    return normalize(pd.concat(frames, ignore_index=True))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--months", required=True, help="YYYY-MM:YYYY-MM")
    import_months(month_range(parser.parse_args().months), s3_client())
