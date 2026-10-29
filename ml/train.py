"""Train, evaluate and (maybe) promote a model from gold.training_dataset.

Chronological split (never shuffled): oldest rows train | next VAL_FRACTION validation | newest TEST_FRACTION test.
Split by row count, not calendar days, so collection gaps in the history archive cannot empty a split.
XGBoost is the served model; persistence ("full now -> full later") and Logistic Regression are baselines only.
Hyperparameters, split, baselines and the promotion rule live in config/model.json (see ml/config.py).
XGBoost is promoted to models/production.json only if it beats promotion.must_beat on validation PR-AUC
and meets promotion.min_pr_auc. Every run writes its model + metadata, promoted or not, and logs its metrics
to model_output/train.log and model_output/metrics.jsonl.

Run: python -m ml.train   (or python -m ml.cli retrain for the whole pipeline)
"""
import json
import logging
import os
import subprocess
from datetime import datetime, timezone

import numpy as np
import pandas as pd
import xgboost as xgb
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (average_precision_score, brier_score_loss, confusion_matrix, f1_score,
                             precision_score, recall_score, roc_auc_score)
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from collector.collector import BRONZE_BUCKET, s3_client
from features.station_features import FEATURE_VERSION, MODEL_FEATURES
from ml.config import load_config
from ml.lakehouse import catalog
from ml.report import append_metrics, save_run

TRAINING_TABLE = os.environ.get("TRAINING_TABLE", "gold.training_dataset")
FORECAST_HORIZON_MINUTES = int(os.environ.get("FORECAST_HORIZON_MINUTES", "20"))
MODEL_BUCKET = os.environ.get("MODEL_BUCKET", BRONZE_BUCKET)
CONFIG = load_config()
log = logging.getLogger("train")


def matrix(df: pd.DataFrame) -> np.ndarray:
    return df[MODEL_FEATURES].astype(float).to_numpy()


def chronological_split(df: pd.DataFrame):
    """df sorted by event_time_utc. Boundaries are timestamps, so no instant is shared between splits."""
    times = df["event_time_utc"]
    val_fraction, test_fraction = CONFIG["split"]["val_fraction"], CONFIG["split"]["test_fraction"]
    val_start = times.iloc[int(len(df) * (1 - val_fraction - test_fraction))]
    test_start = times.iloc[int(len(df) * (1 - test_fraction))]
    return df[times < val_start], df[(times >= val_start) & (times < test_start)], df[times >= test_start]


def best_f1_threshold(y_true, proba) -> float:
    """Chosen on validation only, then applied unchanged to test."""
    grid = np.linspace(0.05, 0.95, 91)
    return float(grid[np.argmax([f1_score(y_true, proba >= t, zero_division=0) for t in grid])])


def calibration(y_true, proba, bins=10) -> list:
    edges = np.linspace(0, 1, bins + 1)
    idx = np.clip(np.digitize(proba, edges) - 1, 0, bins - 1)
    return [{"bin": f"{edges[i]:.1f}-{edges[i + 1]:.1f}", "n": int((idx == i).sum()),
             "mean_predicted": float(proba[idx == i].mean()), "observed_rate": float(y_true[idx == i].mean())}
            for i in range(bins) if (idx == i).any()]


def evaluate(y_true, proba, threshold, full_now) -> dict:
    """full_now: stations already at 0 docks. The product value is warning about stations that are NOT full yet,
    so metrics are also reported on that subset (where the persistence baseline scores zero)."""
    y_pred = proba >= threshold
    tn, fp, fn, tp = confusion_matrix(y_true, y_pred, labels=[False, True]).ravel()
    return {"pr_auc": average_precision_score(y_true, proba), "roc_auc": roc_auc_score(y_true, proba),
            "precision": precision_score(y_true, y_pred, zero_division=0), "recall": recall_score(y_true, y_pred),
            "f1": f1_score(y_true, y_pred), "brier": brier_score_loss(y_true, proba), "threshold": threshold,
            "confusion_matrix": {"tn": int(tn), "fp": int(fp), "fn": int(fn), "tp": int(tp)},
            "positive_rate": float(np.mean(y_true)), "n": int(len(y_true)), "calibration": calibration(y_true, proba),
            "not_full_now": {"pr_auc": average_precision_score(y_true[~full_now], proba[~full_now]),
                             "recall": recall_score(y_true[~full_now], y_pred[~full_now], zero_division=0),
                             "positive_rate": float(np.mean(y_true[~full_now]))}}


def already_trained(s3, snapshot_id: int):
    """Version of a model already trained on this dataset snapshot, horizon and feature version, else None."""
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket=MODEL_BUCKET, Prefix="models/").get("Contents", [])
            if o["Key"].endswith("/metadata.json")]
    for key in sorted(keys, reverse=True)[:30]:  # version names sort by time
        meta = json.loads(s3.get_object(Bucket=MODEL_BUCKET, Key=key)["Body"].read())
        if (meta.get("training_dataset_snapshot_id") == snapshot_id and meta.get("feature_version") == FEATURE_VERSION
                and meta.get("forecast_horizon_minutes") == FORECAST_HORIZON_MINUTES):
            return meta["model_version"]
    return None


def git_commit() -> str:
    try:
        return subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], stderr=subprocess.DEVNULL).decode().strip()
    except (subprocess.CalledProcessError, FileNotFoundError):
        return "unknown"


def main(force: bool = False) -> None:
    table = catalog().load_table(TRAINING_TABLE)
    snapshot_id = table.current_snapshot().snapshot_id
    done = already_trained(s3_client(), snapshot_id)
    if done and not force and os.environ.get("RETRAIN_FORCE") != "1":
        log.info("snapshot %s already has a model (%s): skipped. --force or RETRAIN_FORCE=1 trains anyway.", snapshot_id, done)
        return
    df = table.scan(snapshot_id=snapshot_id).to_pandas()
    df["event_time_utc"] = pd.to_datetime(df["event_time_utc"], utc=True)
    df = df[df["forecast_horizon_minutes"] == FORECAST_HORIZON_MINUTES].sort_values("event_time_utc")
    train, val, test = chronological_split(df)
    log.info("train %s | val %s | test %s  (snapshot %s)", f"{len(train):,}", f"{len(val):,}", f"{len(test):,}", snapshot_id)
    y_train, y_val, y_test = (d["label_full"].to_numpy(bool) for d in (train, val, test))
    full_now = (test["num_docks_available"] == 0).to_numpy()

    results = {}
    persistence = lambda d: (d["num_docks_available"] == 0).to_numpy(float)  # noqa: E731 - "full stays full"
    test_probabilities = {"persistence": persistence(test)}
    results["persistence"] = evaluate(y_test, test_probabilities["persistence"], 0.5, full_now)

    logreg = make_pipeline(SimpleImputer(strategy="median"), StandardScaler(),
                           LogisticRegression(**CONFIG["baselines"]["logistic_regression"]))
    logreg.fit(matrix(train), y_train)  # imputer/scaler are fit on training data only
    lr_val = logreg.predict_proba(matrix(val))[:, 1]
    test_probabilities["logistic_regression"] = logreg.predict_proba(matrix(test))[:, 1]
    results["logistic_regression"] = evaluate(y_test, test_probabilities["logistic_regression"],
                                              best_f1_threshold(y_val, lr_val), full_now)
    results["logistic_regression"]["val_pr_auc"] = average_precision_score(y_val, lr_val)

    dtrain = xgb.DMatrix(matrix(train), label=y_train, feature_names=MODEL_FEATURES)
    dval = xgb.DMatrix(matrix(val), label=y_val, feature_names=MODEL_FEATURES)
    # Early stopping watches the LAST eval set (val). A train sample is evaluated too, only for the loss curve.
    xgb_config = CONFIG["xgboost"]
    train_sample = train.sample(n=min(len(train), xgb_config["train_curve_sample"]), random_state=xgb_config["seed"])
    dtrain_sample = xgb.DMatrix(matrix(train_sample), label=train_sample["label_full"].to_numpy(bool),
                                feature_names=MODEL_FEATURES)
    evals_result = {}
    booster = xgb.train({**xgb_config["params"], "seed": xgb_config["seed"]}, dtrain,
                        num_boost_round=xgb_config["num_boost_round"], evals=[(dtrain_sample, "train"), (dval, "val")],
                        evals_result=evals_result, early_stopping_rounds=xgb_config["early_stopping_rounds"], verbose_eval=False)
    xgb_val = booster.predict(dval, iteration_range=(0, booster.best_iteration + 1))
    xgb_test = booster.predict(xgb.DMatrix(matrix(test), feature_names=MODEL_FEATURES),
                               iteration_range=(0, booster.best_iteration + 1))
    test_probabilities["xgboost"] = xgb_test
    results["xgboost"] = evaluate(y_test, xgb_test, best_f1_threshold(y_val, xgb_val), full_now)
    results["xgboost"]["val_pr_auc"] = average_precision_score(y_val, xgb_val)

    for name, m in results.items():
        log.info(f"{name:20s} PR-AUC {m['pr_auc']:.3f}  ROC-AUC {m['roc_auc']:.3f}  precision {m['precision']:.3f}  "
              f"recall {m['recall']:.3f}  F1 {m['f1']:.3f}  brier {m['brier']:.4f}  @thr {m['threshold']:.2f}  | "
              f"not-full-now PR-AUC {m['not_full_now']['pr_auc']:.3f} recall {m['not_full_now']['recall']:.3f}")

    created_at = datetime.now(timezone.utc)
    model_version = f"xgb-{created_at:%Y%m%d%H%M%S}"
    booster = booster[: booster.best_iteration + 1]  # serve exactly the early-stopped model
    rule = CONFIG["promotion"]
    beats = rule.get("must_beat")
    promoted = (results["xgboost"]["val_pr_auc"] >= rule["min_pr_auc"]
                and (not beats or results["xgboost"]["val_pr_auc"] >= results[beats]["val_pr_auc"]))
    metadata = {
        "model_version": model_version, "algorithm": "xgboost", "hyperparameters": {**xgb_config["params"], "num_boost_round": booster.num_boosted_rounds()},
        "config": CONFIG,
        "training_table": TRAINING_TABLE, "training_dataset_snapshot_id": snapshot_id,
        "training_start": str(train.event_time_utc.min()), "training_end": str(train.event_time_utc.max()),
        "validation_end": str(val.event_time_utc.max()), "test_end": str(test.event_time_utc.max()),
        "data_sources": sorted(df["data_source"].unique().tolist()),
        "feature_version": FEATURE_VERSION, "features": MODEL_FEATURES,
        "forecast_horizon_minutes": FORECAST_HORIZON_MINUTES, "evaluation_metrics": results,
        "promoted": promoted, "git_commit": git_commit(), "created_at": created_at.isoformat(),
    }

    s3 = s3_client()
    model_key = f"models/{model_version}/model.json"
    s3.put_object(Bucket=MODEL_BUCKET, Key=model_key, Body=bytes(booster.save_raw("json")))
    s3.put_object(Bucket=MODEL_BUCKET, Key=f"models/{model_version}/metadata.json",
                  Body=json.dumps(metadata, indent=2, default=float).encode())
    if promoted:
        pointer = {"model_version": model_version, "model_key": model_key, "feature_version": FEATURE_VERSION,
                   "forecast_horizon_minutes": FORECAST_HORIZON_MINUTES, "promoted_at": created_at.isoformat()}
        s3.put_object(Bucket=MODEL_BUCKET, Key="models/production.json", Body=json.dumps(pointer).encode())
    report = save_run(metadata, {"n_train": len(train), "n_val": len(val), "n_test": len(test)}, evals_result,
                      y_test, test_probabilities)
    append_metrics(metadata)
    log.info("%s saved to s3://%s/models/%s/  promoted=%s | report: %s/ (and model_output/runs.csv, metrics.jsonl, history.png)",
             model_version, MODEL_BUCKET, model_version, promoted, report)


if __name__ == "__main__":
    from argparse import ArgumentParser

    from ml.report import setup_logging

    parser = ArgumentParser()
    parser.add_argument("--force", action="store_true", help="train even if this snapshot already has a model")
    setup_logging()
    main(force=parser.parse_args().force)
