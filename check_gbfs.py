"""Health check for a GBFS feed. Usage: GBFS_URL=<gbfs.json url> python check_gbfs.py"""
import json
import os
import sys
import time

from collector.collector import feed_urls, fetch, last_updated_epoch

GBFS_URL = os.environ.get("GBFS_URL", "https://api.cyclocity.fr/contracts/lyon/gbfs/v3/gbfs.json")
MAX_AGE_SECONDS = int(os.environ.get("GBFS_MAX_AGE_SECONDS", "300"))
OUT_DIR = os.environ.get("GBFS_OUT_DIR", "gbfs_output")
INFO_FIELDS = {"station_id", "name", "lat", "lon", "capacity"}
STATUS_FIELDS = {
    "station_id", "num_docks_available",
    "is_renting", "is_returning", "is_installed", "last_reported",
}
VEHICLE_FIELDS = {"bike_id", "lat", "lon", "is_reserved", "is_disabled"}  # v3 renames bike_id -> vehicle_id
# GBFS v3 renamed free_bike_status -> vehicle_status and data.bikes -> data.vehicles
VEHICLE_FEEDS = ("vehicle_status", "free_bike_status")


def records(payload: dict) -> list:
    data = payload["data"]
    return next((data[k] for k in ("stations", "vehicles", "bikes") if k in data), [])


def check_fields(label: str, rows: list, required: set) -> list:
    if not rows:
        return [f"{label}: no records"]
    missing = required - set(rows[0])
    return [f"{label}: missing fields {sorted(missing)}"] if missing else []


def print_fields(label: str, payload: dict) -> None:
    """Every field seen across all records, with how many records have it and an example value."""
    rows = records(payload)
    print(f"\n== {label}: {len(rows)} records, top-level keys {sorted(payload)}")
    seen = {}
    for row in rows:
        for field, value in row.items():
            count, example = seen.get(field, (0, value))
            seen[field] = (count + 1, example)
    for field, (count, example) in sorted(seen.items()):
        print(f"  {field:<32} {type(example).__name__:<6} {count:>5}/{len(rows)}  e.g. {json.dumps(example)[:60]}")


def main() -> int:
    problems = []
    try:
        urls = feed_urls(fetch(GBFS_URL))
        vehicle_feed = next((f for f in VEHICLE_FEEDS if f in urls), None)
        payloads = {name: fetch(urls[name]) for name in ("station_information", "station_status", vehicle_feed) if name}
    except Exception as exc:  # network/JSON/schema failure = API not working
        print(f"FAIL: {exc!r}")
        return 1

    os.makedirs(OUT_DIR, exist_ok=True)
    for name, payload in payloads.items():
        path = os.path.join(OUT_DIR, f"{name}.json")
        with open(path, "w") as f:
            json.dump(payload, f, indent=4)
        print(f"saved {path}")
        print_fields(name, payload)

    problems += check_fields("station_information", records(payloads["station_information"]), INFO_FIELDS)
    problems += check_fields("station_status", records(payloads["station_status"]), STATUS_FIELDS)
    status_rows = records(payloads["station_status"])
    if status_rows and not {"num_bikes_available", "num_vehicles_available"} & set(status_rows[0]):  # v3 renamed it
        problems.append("station_status: missing num_bikes_available / num_vehicles_available")
    if vehicle_feed is None:
        print("\nno vehicle feed published")
    elif records(payloads[vehicle_feed]):  # empty is normal for dock-only systems like Citi Bike
        problems += check_fields(vehicle_feed, records(payloads[vehicle_feed]),
                                 VEHICLE_FIELDS if vehicle_feed == "free_bike_status"
                                 else VEHICLE_FIELDS - {"bike_id"} | {"vehicle_id"})

    age = time.time() - last_updated_epoch(payloads["station_status"])
    if age > MAX_AGE_SECONDS:
        problems.append(f"station_status stale: {age:.0f}s old (max {MAX_AGE_SECONDS}s)")

    counts = " ".join(f"{name}={len(records(p))}" for name, p in payloads.items())
    print(f"\nrecords: {counts} age={age:.0f}s")
    for p in problems:
        print(f"PROBLEM: {p}")
    print("OK" if not problems else "FAIL")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
