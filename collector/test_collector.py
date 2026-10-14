"""Run: python -m collector.test_collector  (no network, no AWS)."""
import gzip
import json
from datetime import datetime, timezone

from collector import collector

DISCOVERY = {"data": {"en": {"feeds": [{"name": "station_status", "url": "http://x/status"}]}}}
STATUS = {"last_updated": 1791254106, "ttl": 5, "data": {"stations": [{"station_id": "1", "num_docks_available": 3}]}}


class FakeS3:
    def __init__(self):
        self.puts = []

    def put_object(self, **kw):
        self.puts.append(kw)


def test_collect_writes_wrapped_snapshot():
    s3 = FakeS3()
    pages = {collector.GBFS_URL: DISCOVERY, "http://x/status": STATUS}
    keys = collector.collect(["station_status"], s3=s3, fetch_fn=pages.__getitem__)
    assert len(keys) == 1 and keys[0].startswith("bronze/gbfs/station_status/system_id=velov-lyon/dt=")
    record = json.loads(gzip.decompress(s3.puts[0]["Body"]))
    assert record["payload"] == STATUS  # original JSON preserved untouched
    assert record["system_id"] == "velov-lyon" and record["country"] == "FR" and record["ingested_at"].endswith("Z")


def test_bronze_key_is_utc_partitioned():
    key = collector.bronze_key("station_status", datetime(2026, 10, 9, 7, 5, 1, tzinfo=timezone.utc))
    assert key == "bronze/gbfs/station_status/system_id=velov-lyon/dt=2026-10-09/hour=07/20261009T070501000000Z.json.gz"


def test_gbfs_v3_discovery_and_timestamp():
    assert collector.feed_urls({"data": {"feeds": [{"name": "station_status", "url": "u"}]}}) == {"station_status": "u"}
    assert collector.last_updated_epoch({"last_updated": "2026-10-09T04:19:31Z"}) == 1791519571
    collector.validate("station_status", {"last_updated": "2026-10-09T04:19:31+00:00", "data": {"stations": []}})


def test_validate_rejects_bad_payload():
    for bad in ({}, {"last_updated": 1, "data": {}}, {"last_updated": "yesterday", "data": {"stations": []}}):
        try:
            collector.validate("station_status", bad)
        except ValueError:
            continue
        raise AssertionError(f"accepted {bad}")


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
    print("ok")
