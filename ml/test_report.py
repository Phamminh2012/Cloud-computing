"""Run: python -m ml.test_report  (synthetic data, writes to a temp dir)"""
import os
import tempfile

import numpy as np

os.environ["MODEL_OUTPUT_DIR"] = tempfile.mkdtemp()
from ml import report  # noqa: E402  (reads MODEL_OUTPUT_DIR at import)


def fake_metadata(version: str) -> dict:
    score = {"pr_auc": .8, "roc_auc": .9, "f1": .7, "precision": .7, "recall": .7, "brier": .03,
             "calibration": [{"mean_predicted": .1, "observed_rate": .12}, {"mean_predicted": .9, "observed_rate": .85}]}
    return {"model_version": version, "created_at": "2026-10-14T00:00:00+00:00", "promoted": True,
            "training_dataset_snapshot_id": 1, "training_start": "a", "training_end": "b", "test_end": "c",
            "hyperparameters": {"num_boost_round": 5},
            "evaluation_metrics": {m: dict(score) for m in report.MODELS}}


def test_runs_are_appended_and_plots_written():
    rng = np.random.default_rng(0)
    y = rng.random(500) < .2
    proba = {m: np.clip(y * .6 + rng.random(500) * .4, 0, 1) for m in report.MODELS}
    curve = {"logloss": [.5, .4, .3, .25, .24], "aucpr": [.5, .6, .7, .75, .76]}
    for version in ("xgb-1", "xgb-2"):
        folder = report.save_run(fake_metadata(version), {"n_train": 1, "n_val": 1, "n_test": 1},
                                 {"train": curve, "val": curve}, y, proba)
    for name in ("training_curve.png", "pr_curve.png", "roc_curve.png", "calibration.png", "metadata.json"):
        assert (folder / name).stat().st_size > 0, name
    assert (report.OUTPUT_DIR / "history.png").stat().st_size > 0
    lines = (report.OUTPUT_DIR / "runs.csv").read_text().strip().splitlines()
    assert len(lines) == 3 and lines[0].startswith("model_version")  # header + two runs


if __name__ == "__main__":
    test_runs_are_appended_and_plots_written()
    print("ok")
