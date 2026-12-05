"""Run: python -m processor.test_processor"""
import gzip
import json
from datetime import datetime, timezone

from processor import processor as p
from processor.normalize import key_for_time

ENV = {"system_id": "velov-lyon", "city_id": "lyon", "country": "FR", "timezone": "Europe/Paris"}


def snapshot(minute, docks=3, **over):
    st = {"station_id": "1", "num_vehicles_available": 10, "num_docks_available": docks, "is_renting": True,
          "is_returning": True, "is_installed": True, "last_reported": 1791519000, **over}
    at = datetime(2026, 10, 9, 4, minute, tzinfo=timezone.utc)
    return at, {**ENV, "ingested_at": at.isoformat().replace("+00:00", "Z"),
                "payload": {"last_updated": 1791519000, "data": {"stations": [st]}}}


def predict(vectors):
    return [0.9 if v[p.MODEL_FEATURES.index("num_docks_available")] == 0 else 0.1 for v in vectors]


def test_validate_rules():
    at, env = snapshot(0)
    row = p.normalize_status(env, {"1": 20})[0]
    assert p.validate(row, at) is None
    assert p.validate({**row, "num_docks_available": -1}, at) == "SEMANTIC_NEGATIVE_DOCKS"
    assert p.validate({**row, "num_docks_available": "3"}, at) == "SCHEMA_INVALID_NUM_DOCKS_AVAILABLE"
    assert p.validate({**row, "event_time_utc": "2026-10-09T05:00:00Z"}, at) == "SEMANTIC_EVENT_TIME_IN_FUTURE"
    assert p.validate({**row, "station_id": None}, at) == "SCHEMA_MISSING_ID"
    assert p.validate({**row, "is_renting": "yes"}, at) == "SCHEMA_INVALID_OPERATIONAL_FLAG"


def test_score_snapshot_builds_history_and_flags_bad_rows():
    histories = {}
    _, env0 = snapshot(0, docks=4)
    _, env1 = snapshot(5, docks=0)
    p.score_snapshot(env0, {"1": 20}, histories, predict, "v1")
    [pred], rejected = p.score_snapshot(env1, {"1": 20}, histories, predict, "v1")
    assert pred["full_probability"] == 0.9 and pred["current_docks_available"] == 0 and not rejected
    assert pred["current_vehicles_available"] == 10
    assert [d for _, d in histories["velov-lyon:1"]] == [4, 0]
    assert p.score_snapshot(env1, {"1": 20}, histories, predict, "v1")[0] == []  # replayed snapshot: ignored
    _, bad = snapshot(6, num_docks_available=-3)
    assert p.score_snapshot(bad, {}, histories, predict, "v1")[1][0]["error_code"] == "SEMANTIC_NEGATIVE_DOCKS"


class FakeS3:
    class exceptions:
        class NoSuchKey(Exception):
            pass

    def __init__(self):
        self.objects = {}

    def put_object(self, Bucket, Key, Body, **_):
        self.objects[Key] = Body

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise self.exceptions.NoSuchKey
        return {"Body": type("B", (), {"read": lambda _s, b=self.objects[Key]: b})()}

    def list_objects_v2(self, Bucket, Prefix, StartAfter="", **_):
        return {"Contents": [{"Key": k} for k in sorted(self.objects) if k.startswith(Prefix) and k > StartAfter]}


class FakeTable:
    def __init__(self):
        self.items = {}

    def batch_writer(self, overwrite_by_pkeys):
        table = self

        class W:
            def __enter__(self): return self
            def __exit__(self, *a): pass
            def put_item(self, Item): table.items[Item["station_key"]] = Item
        return W()


def test_run_is_incremental_and_throttles_writes():
    s3, table = FakeS3(), FakeTable()
    for minute in (0, 1, 2):
        at, env = snapshot(minute, docks=3)
        s3.objects[key_for_time("station_status", at) + ".json.gz"] = gzip.compress(json.dumps(env).encode())
    now = datetime(2026, 10, 9, 4, 3, tzinfo=timezone.utc)
    assert p.run(s3, table, model=(predict, "v1"), now=now) == 3
    assert p.run(s3, table, model=(predict, "v1"), now=now) == 0  # nothing new
    assert float(table.items["velov-lyon:1"]["full_probability"]) == 0.1
    assert json.loads(gzip.decompress(s3.objects[p.STATE_KEY]))["last_key"].endswith("T040200000000Z.json.gz")
    assert len(json.loads(gzip.decompress(s3.objects[p.STATE_KEY]))["published"]) == 1  # 2 unchanged writes skipped


def test_first_run_without_state_when_s3_denies_missing_key():
    """AWS returns AccessDenied instead of NoSuchKey when the role cannot list the bucket root."""
    class Denied(Exception):
        response = {"Error": {"Code": "AccessDenied"}}

    class DenyingS3(FakeS3):
        def get_object(self, Bucket, Key):
            if Key not in self.objects:
                raise Denied
            return super().get_object(Bucket, Key)

    s3 = DenyingS3()
    assert p.load_state(s3) == {"last_key": None, "histories": {}, "published": {}}
    s3.objects[p.STATE_KEY] = b"exists but unreadable"
    s3.get_object = lambda Bucket, Key: (_ for _ in ()).throw(Denied())
    try:
        p.load_state(s3)
        raise AssertionError("a denied read of an existing state must not reset it")
    except Denied:
        pass


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
    print("ok")
