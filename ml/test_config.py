"""Run: python -m ml.test_config"""
import json
import tempfile
from pathlib import Path

from ml.config import load_config


def write(config: dict) -> Path:
    path = Path(tempfile.mkdtemp()) / "model.json"
    path.write_text(json.dumps(config))
    return path


def test_default_config_is_valid():
    config = load_config()
    assert config["algorithm"] == "xgboost" and config["promotion"]["must_beat"] in config["baselines"]


def test_bad_configs_are_rejected():
    good = load_config()
    for change in ({"algorithm": "logistic_regression"}, {"split": {"val_fraction": .6, "test_fraction": .6}},
                   {"promotion": {"min_pr_auc": .3, "must_beat": "nope"}}):
        try:
            load_config(write({**good, **change}))
        except ValueError:
            continue
        raise AssertionError(change)


if __name__ == "__main__":
    test_default_config_is_valid()
    test_bad_configs_are_rejected()
    print("ok")
