"""Build gold.training_dataset: features (shared online code) + future labels, written to Iceberg.

Sources:
  history  external archive months imported into Bronze (pretraining)
  silver   our own silver.station_observations (fine-tuning / retraining once enough data exists)

Run: python -m ml.build_dataset --source history --months 2025-10:2026-09
     python -m ml.build_dataset --source silver
"""
import argparse
import hashlib
import json
import os
from concurrent.futures import ProcessPoolExecutor

import pandas as pd
import pyarrow as pa

from collector.collector import s3_client
from features.station_features import FEATURE_VERSION, MODEL_FEATURES, update
from ml.history import load_observations, month_files, month_range
from features.station_features import WINDOW_MINUTES
from ml.labels import LABEL_EVIDENCE_TOLERANCE_MINUTES, add_labels, feature_window_covered
from ml.lakehouse import catalog

FORECAST_HORIZON_MINUTES = int(os.environ.get("FORECAST_HORIZON_MINUTES", "20"))
TRAINING_TABLE = os.environ.get("TRAINING_TABLE", "gold.training_dataset")
OBS_COLUMNS = ["system_id", "station_id", "station_key", "timezone", "event_time_utc", "num_docks_available",
               "num_vehicles_available", "capacity", "is_installed", "is_renting", "is_returning", "is_stale"]


FORCE = os.environ.get("RETRAIN_FORCE") == "1"  # rebuild even if the inputs did not change


def input_fingerprint(source: str, inputs: list) -> str:
    """Same fingerprint = same dataset. Covers the data plus the settings that change features or labels.
    Editing the feature or label code without bumping FEATURE_VERSION needs RETRAIN_FORCE=1."""
    settings = [source, inputs, FEATURE_VERSION, FORECAST_HORIZON_MINUTES, WINDOW_MINUTES, LABEL_EVIDENCE_TOLERANCE_MINUTES]
    return hashlib.sha256(json.dumps(settings, sort_keys=True, default=str).encode()).hexdigest()[:16]


def unchanged(fingerprint: str) -> bool:
    try:
        return catalog().load_table(TRAINING_TABLE).properties.get("input_fingerprint") == fingerprint
    except Exception:  # table does not exist yet
        return False


def none_if_na(value):
    return None if pd.isna(value) else value


def station_features(group: pd.DataFrame) -> list:
    """Replay one station's observations through the streaming feature function, in event-time order."""
    history, rows = [], []
    tz = group["timezone"].iloc[0]
    for obs in group[OBS_COLUMNS].itertuples(index=False):
        obs = {k: none_if_na(v) for k, v in obs._asdict().items()}
        obs["event_time_utc"] = obs["event_time_utc"].to_pydatetime()
        history, features = update(history, obs, tz)
        rows.append(None if features is None else [features[n] for n in MODEL_FEATURES])
    return rows


def compute_features(obs: pd.DataFrame) -> pd.DataFrame:
    obs = obs.sort_values(["station_key", "event_time_utc"]).reset_index(drop=True)
    groups = [g for _, g in obs.groupby("station_key", sort=False)]
    with ProcessPoolExecutor() as pool:
        per_station = list(pool.map(station_features, groups, chunksize=8))
    values = [row for rows in per_station for row in rows]
    keep = [v is not None for v in values]
    features = pd.DataFrame([v for v in values if v is not None], columns=MODEL_FEATURES)
    return pd.concat([obs[keep].reset_index(drop=True), features.drop(columns=[
        c for c in MODEL_FEATURES if c in obs.columns])], axis=1)


def load_silver() -> pd.DataFrame:
    df = catalog().load_table("silver.station_observations").scan(selected_fields=tuple(OBS_COLUMNS)).to_pandas()
    df["event_time_utc"] = pd.to_datetime(df["event_time_utc"], utc=True)
    return df


def build(obs: pd.DataFrame, source: str) -> pd.DataFrame:
    labeled = add_labels(obs, FORECAST_HORIZON_MINUTES)
    labeled["window_covered"] = feature_window_covered(labeled, WINDOW_MINUTES)
    dataset = compute_features(labeled)  # all rows: state must see every observation, even unusable ones
    dataset = dataset[dataset["label_valid"] & dataset["window_covered"]].copy()
    dataset["data_source"] = source
    dataset["feature_version"] = FEATURE_VERSION
    dataset["forecast_horizon_minutes"] = FORECAST_HORIZON_MINUTES
    columns = ["system_id", "station_id", "station_key", "event_time_utc", *MODEL_FEATURES,
               "is_installed", "is_renting", "is_returning", "target_time", "target_docks", "label_full",
               "data_source", "feature_version", "forecast_horizon_minutes"]
    return dataset[columns].astype({"capacity": "Int64", "target_docks": "Int64", "docks_lag_15m": "Int64",
                                    "docks_lag_30m": "Int64", "delta_docks_15m": "Int64", "delta_docks_30m": "Int64"})


def write(dataset: pd.DataFrame, fingerprint: str) -> int:
    """Overwrite the training table; returns the new Iceberg snapshot id (recorded in model metadata)."""
    arrow = pa.Table.from_pandas(dataset, preserve_index=False)
    lake = catalog()
    lake.create_namespace_if_not_exists("gold")
    table = lake.create_table_if_not_exists(TRAINING_TABLE, schema=arrow.schema)
    table.overwrite(arrow)
    with table.transaction() as tx:  # a property change does not create a data snapshot
        tx.set_properties({"input_fingerprint": fingerprint})
    return table.current_snapshot().snapshot_id


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", choices=["history", "silver"], required=True)
    parser.add_argument("--months", help="YYYY-MM:YYYY-MM (history source)")
    args = parser.parse_args()
    if args.source == "history":
        months, s3 = month_range(args.months), s3_client()
        fingerprint = input_fingerprint("history", month_files(months, s3))
    else:
        fingerprint = input_fingerprint("silver", [catalog().load_table("silver.station_observations").current_snapshot().snapshot_id])
    if unchanged(fingerprint) and not FORCE:
        print(f"{TRAINING_TABLE} already built from these inputs ({fingerprint}): skipped. RETRAIN_FORCE=1 rebuilds anyway.")
        raise SystemExit(0)
    observations = load_observations(months, s3) if args.source == "history" else load_silver()
    print(f"observations: {len(observations):,}")
    data = build(observations, args.source)
    print(f"training rows: {len(data):,}  positive rate: {data['label_full'].mean():.3%}  "
          f"range: {data['event_time_utc'].min()} .. {data['event_time_utc'].max()}")
    print(f"{TRAINING_TABLE} snapshot_id: {write(data, fingerprint)}")
