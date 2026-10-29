"""Training configuration: config/model.json is the single source of truth (MODEL_CONFIG overrides the path).

Forecast horizon and feature version are shared with the worker and Flink jobs, so they stay in the environment
and in features/station_features.py.
"""
import json
import os
from pathlib import Path

CONFIG_PATH = Path(os.environ.get("MODEL_CONFIG", Path(__file__).resolve().parent.parent / "config" / "model.json"))


def load_config(path: Path = CONFIG_PATH) -> dict:
    config = json.loads(Path(path).read_text())
    if config.get("algorithm") != "xgboost":
        raise ValueError(f"{path}: only algorithm 'xgboost' is supported, got {config.get('algorithm')!r}")
    split = config["split"]
    if not 0 < split["val_fraction"] + split["test_fraction"] < 1:
        raise ValueError(f"{path}: val_fraction + test_fraction must be between 0 and 1")
    must_beat = config["promotion"].get("must_beat")
    if must_beat and must_beat not in config["baselines"]:
        raise ValueError(f"{path}: promotion.must_beat {must_beat!r} is not in baselines")
    return config
