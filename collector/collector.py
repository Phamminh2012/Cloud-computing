"""GBFS collector: fetch feeds and archive them unchanged to Bronze (S3, or the local S3-compatible store).

AWS:   Lambda handler `collector.handler`, triggered by EventBridge with {"feeds": [...]}.
Local: python -m collector.collector   (loops forever; set S3_ENDPOINT_URL for the local S3 store)

Processing is done by processor.processor (S3-triggered), so Bronze is always the replay source.
"""
import gzip
import json
import logging
import os
import time
import urllib.request
from datetime import datetime, timezone

GBFS_URL = os.environ.get("GBFS_URL", "https://api.cyclocity.fr/contracts/lyon/gbfs/v3/gbfs.json")
SYSTEM_ID = os.environ.get("SYSTEM_ID", "velov-lyon")
CITY_ID = os.environ.get("CITY_ID", "lyon")
COUNTRY = os.environ.get("COUNTRY", "FR")  # ISO 3166-1 alpha-2
TIMEZONE = os.environ.get("TIMEZONE", "Europe/Paris")  # IANA; used for local_hour features
BRONZE_BUCKET = os.environ.get("BRONZE_BUCKET", "lakehouse")
BRONZE_PREFIX = os.environ.get("BRONZE_PREFIX", "bronze/gbfs")
POLL_INTERVAL_SECONDS = int(os.environ.get("POLL_INTERVAL_SECONDS", "60"))
INFO_INTERVAL_SECONDS = int(os.environ.get("INFO_INTERVAL_SECONDS", "3600"))
FETCH_RETRIES = 3

log = logging.getLogger("collector")
log.setLevel(logging.INFO)


def log_event(message: str, **fields) -> None:
    log.info(json.dumps({"component": "collector", "system_id": SYSTEM_ID, "message": message, **fields}))


def fetch(url: str) -> dict:
    for attempt in range(FETCH_RETRIES):
        try:
            with urllib.request.urlopen(url, timeout=10) as resp:
                return json.load(resp)
        except Exception:
            if attempt == FETCH_RETRIES - 1:
                raise
            time.sleep(2 ** attempt)


def feed_urls(discovery: dict) -> dict:
    data = discovery["data"]
    # v3: data.feeds; v1/v2: data.<language>.feeds
    feeds = data["feeds"] if "feeds" in data else next(iter(data.values()))["feeds"]
    return {f["name"]: f["url"] for f in feeds}


def last_updated_epoch(payload: dict) -> int:
    """v1/v2 send POSIX seconds; v3 sends an RFC 3339 string."""
    value = payload["last_updated"]
    if isinstance(value, str):
        return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp())
    return int(value)


def validate(feed: str, payload: dict) -> None:
    """Basic response check only; real validation happens in the processor."""
    try:
        last_updated_epoch(payload)
    except (KeyError, TypeError, ValueError):
        raise ValueError(f"{feed}: missing or invalid last_updated")
    if not isinstance(payload.get("data", {}).get("stations"), list):
        raise ValueError(f"{feed}: missing data.stations list")


def bronze_key(feed: str, ingested_at: datetime) -> str:
    ts = ingested_at.strftime("%Y%m%dT%H%M%S%fZ")
    return (f"{BRONZE_PREFIX}/{feed}/system_id={SYSTEM_ID}/"
            f"dt={ingested_at:%Y-%m-%d}/hour={ingested_at:%H}/{ts}.json.gz")


def envelope(feed: str, url: str, payload: dict, ingested_at: datetime) -> dict:
    return {
        "system_id": SYSTEM_ID,
        "country": COUNTRY,
        "city_id": CITY_ID,
        "timezone": TIMEZONE,
        "feed": feed,
        "source_url": url,
        "ingested_at": ingested_at.isoformat().replace("+00:00", "Z"),
        "payload": payload,
    }


def s3_client():
    import boto3  # bundled in the Lambda runtime; pip install boto3 locally
    return boto3.client("s3", endpoint_url=os.environ.get("S3_ENDPOINT_URL") or None)


def collect(feeds: list, s3=None, fetch_fn=fetch) -> list:
    s3 = s3 or s3_client()
    urls = feed_urls(fetch_fn(GBFS_URL))
    keys = []
    for feed in feeds:
        payload = fetch_fn(urls[feed])
        validate(feed, payload)
        ingested_at = datetime.now(timezone.utc)
        key = bronze_key(feed, ingested_at)
        body = gzip.compress(json.dumps(envelope(feed, urls[feed], payload, ingested_at)).encode())
        s3.put_object(Bucket=BRONZE_BUCKET, Key=key, Body=body,
                      ContentType="application/json", ContentEncoding="gzip")
        log_event("bronze snapshot written", feed=feed, key=key,
                  stations=len(payload["data"]["stations"]), source_last_updated=last_updated_epoch(payload))
        keys.append(key)
    return keys


def handler(event, context):
    feeds = (event or {}).get("feeds", ["station_status"])
    return {"keys": collect(feeds)}


def main() -> None:
    logging.basicConfig(format="%(message)s")
    s3 = s3_client()
    last_info = float("-inf")
    while True:
        started = time.monotonic()
        feeds = ["station_status"]
        if started - last_info >= INFO_INTERVAL_SECONDS:
            feeds.append("station_information")
        try:
            collect(feeds, s3=s3)
            if "station_information" in feeds:
                last_info = started
        except Exception as exc:  # keep polling; one bad cycle must not kill the collector
            log_event("collect failed", error=repr(exc))
        time.sleep(max(0.0, POLL_INTERVAL_SECONDS - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
