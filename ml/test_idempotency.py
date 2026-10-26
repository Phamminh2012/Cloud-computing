"""Run: python -m ml.test_idempotency  (no network)"""
import io
import json

from ml.build_dataset import input_fingerprint
from ml.train import FEATURE_VERSION, FORECAST_HORIZON_MINUTES, already_trained


def test_fingerprint_is_stable_and_sensitive():
    files = [("bronze/x/Sep.parquet", 100, "etag1")]
    assert input_fingerprint("history", files) == input_fingerprint("history", list(files))
    assert input_fingerprint("history", files) != input_fingerprint("history", files + [("bronze/x/Oct.parquet", 90, "e2")])
    assert input_fingerprint("history", files) != input_fingerprint("history", [("bronze/x/Sep.parquet", 100, "etag2")])  # replaced file
    assert input_fingerprint("history", files) != input_fingerprint("silver", files)


class FakeS3:
    def __init__(self, models: dict):
        self.models = models

    def list_objects_v2(self, **kw):
        return {"Contents": [{"Key": f"models/{v}/metadata.json"} for v in self.models]}

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(json.dumps(self.models[Key.split("/")[1]]).encode())}


def test_already_trained_matches_snapshot_horizon_and_features():
    meta = {"model_version": "xgb-1", "training_dataset_snapshot_id": 7, "feature_version": FEATURE_VERSION,
            "forecast_horizon_minutes": FORECAST_HORIZON_MINUTES}
    s3 = FakeS3({"xgb-1": meta})
    assert already_trained(s3, 7) == "xgb-1"
    assert already_trained(s3, 8) is None                                   # a rebuilt dataset has a new snapshot
    other = FakeS3({"xgb-1": {**meta, "feature_version": "station_features_v2"}})
    assert already_trained(other, 7) is None                                # new feature math: retrain


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
    print("ok")
