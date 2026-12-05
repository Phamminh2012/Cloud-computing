#!/usr/bin/env python3
"""Run the processor Lambda handler from dist/processor.zip on one real Bronze snapshot, offline.

    scripts/build_processor.sh && python3 scripts/test_processor_local.py

On the host it only needs Docker: it re-runs itself inside the same Lambda base image the package is
built for (python3.12, arm64), unpacks dist/processor.zip there and imports the handler from it, so it
tests the real artifact. Nothing touches AWS:
  - S3 is an in-memory stand-in serving tests/fixtures/ (Bronze files + the model under models/),
    so the model is loaded from the local path tests/fixtures/models/<version>/model.json
  - DynamoDB is an in-memory table
  - the clock is set to 1 minute after the snapshot, as if the Lambda ran right after the collector,
    so the output is the same on every run
Prints the number of stations scored and 3 example rows.
"""
import argparse
import io
import json
import os
import platform
import subprocess
import sys
import tempfile
import zipfile
from datetime import datetime, timedelta, timezone

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
IMAGE = "public.ecr.aws/lambda/python:3.12@sha256:b327a528f50b83d3f53d7a6179de586e6439893dba7647c10746aade8cfff4c9"
FIXTURES = os.path.join(REPO, "tests", "fixtures")
STATUS_KEY = ("bronze/gbfs/station_status/system_id=velov-lyon/dt=2026-10-31/hour=14/"
              "20261031T141617071660Z.json.gz")


def in_lambda_runtime() -> bool:
    return platform.machine() == "aarch64" and sys.version_info[:2] == (3, 12) and os.path.isdir("/var/lang")


def rerun_in_docker(args) -> int:
    cmd = ["docker", "run", "--rm", "--platform", "linux/arm64", "--entrypoint", "python",
           "-v", f"{REPO}:/repo:ro", "-w", "/repo", IMAGE, "scripts/test_processor_local.py",
           "--package", os.path.relpath(os.path.abspath(args.package), REPO)]
    return subprocess.call(cmd)


class FakeS3:
    """The four S3 calls the processor makes, served from a dict {key: bytes}."""

    class exceptions:
        class NoSuchKey(Exception):
            pass

    def __init__(self, objects: dict):
        self.objects = objects

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise self.exceptions.NoSuchKey(Key)
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body):
        self.objects[Key] = Body

    def list_objects_v2(self, Bucket, Prefix, StartAfter="", ContinuationToken=None):
        keys = sorted(k for k in self.objects if k.startswith(Prefix) and k > StartAfter)
        return {"Contents": [{"Key": k} for k in keys], "IsTruncated": False}


class FakeTable:
    def __init__(self):
        self.items = {}

    def batch_writer(self, overwrite_by_pkeys=None):
        table = self

        class Writer:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def put_item(self, Item):
                table.items[Item["station_key"]] = Item

        return Writer()


def load_fixtures() -> dict:
    objects = {}
    for dirpath, _, files in os.walk(FIXTURES):
        for name in files:
            path = os.path.join(dirpath, name)
            objects[os.path.relpath(path, FIXTURES).replace(os.sep, "/")] = open(path, "rb").read()
    return objects


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--package", default=os.path.join(REPO, "dist", "processor.zip"))
    args = parser.parse_args()
    if not os.path.exists(args.package):
        sys.exit(f"{args.package} not found: run scripts/build_processor.sh first")
    if not in_lambda_runtime():
        return rerun_in_docker(args)

    pkg = tempfile.mkdtemp(prefix="processor-")
    zipfile.ZipFile(args.package).extractall(pkg)
    sys.path.insert(0, pkg)  # import the handler and its dependencies from the package, not the repo
    import processor.normalize as normalize
    import processor.processor as proc

    snapshot_at = datetime.strptime(STATUS_KEY.rsplit("/", 1)[-1][:21], "%Y%m%dT%H%M%S%f").replace(tzinfo=timezone.utc)

    class FrozenClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return snapshot_at + timedelta(minutes=1)

    normalize.datetime = proc.datetime = FrozenClock
    s3, table, scored = FakeS3(load_fixtures()), FakeTable(), []
    real_score = proc.score_snapshot

    def spy(*a, **kw):
        predictions, rejected = real_score(*a, **kw)
        scored.extend(predictions)
        return predictions, rejected

    proc.score_snapshot, proc.s3_client, proc.online_table = spy, lambda: s3, lambda: table
    result = proc.handler({"Records": [{"s3": {"object": {"key": STATUS_KEY}}}]}, None)

    print(f"package: {os.path.relpath(args.package, REPO)} (handler processor.processor.handler)")
    print(f"model: {proc._model['version']} loaded from tests/fixtures/models/{proc._model['version']}/model.json")
    print(f"bronze file: {STATUS_KEY}")
    print(f"handler returned: {result}")
    print(f"stations scored: {len(scored)}  (DynamoDB rows written: {len(table.items)})")
    operational = [p for p in scored if p["is_operational"]]
    print(f"operational stations: {len(operational)}")
    print("3 example rows (operational stations, highest full probability first):")
    for p in sorted(operational, key=lambda p: (-p["full_probability"], p["station_id"]))[:3]:
        row = {k: p[k] for k in ("station_id", "current_docks_available", "capacity", "is_operational", "forecast_time")}
        print(json.dumps({**row, "full_probability": round(p["full_probability"], 4)}, default=lambda v: v.isoformat()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
