"""Per-run training report: appends one row to model_output/runs.csv and writes curves for this run.

model_output/
  runs.csv                 one row per training run (appended, never rewritten)
  metrics.jsonl            one JSON line per model per run: scores, threshold, confusion matrix (appended)
  train.log                human-readable log of every pipeline/training run (appended)
  history.png              PR-AUC / ROC-AUC of every run, in order
  <model_version>/         training_curve.png (loss), pr_curve.png, roc_curve.png, calibration.png, metadata.json
"""
import csv
import json
import logging
import os
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
from sklearn.metrics import precision_recall_curve, roc_curve  # noqa: E402

OUTPUT_DIR = Path(os.environ.get("MODEL_OUTPUT_DIR", "model_output"))
MODELS = ("persistence", "logistic_regression", "xgboost")
SCORES = ("pr_auc", "roc_auc", "f1", "precision", "recall", "brier")
RUN_COLUMNS = ["model_version", "created_at", "promoted", "snapshot_id", "training_start", "training_end",
               "test_end", "n_train", "n_val", "n_test", "best_iteration",
               *[f"{m}_{s}" for m in MODELS for s in SCORES]]


def run_row(metadata: dict, sizes: dict) -> dict:
    row = {"model_version": metadata["model_version"], "created_at": metadata["created_at"],
           "promoted": metadata["promoted"], "snapshot_id": metadata["training_dataset_snapshot_id"],
           "training_start": metadata["training_start"], "training_end": metadata["training_end"],
           "test_end": metadata["test_end"], "best_iteration": metadata["hyperparameters"]["num_boost_round"], **sizes}
    for model in MODELS:
        row.update({f"{model}_{s}": round(metadata["evaluation_metrics"][model][s], 5) for s in SCORES})
    return row


def append_run(row: dict) -> None:
    OUTPUT_DIR.mkdir(exist_ok=True)
    path = OUTPUT_DIR / "runs.csv"
    new_file = not path.exists()
    with open(path, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=RUN_COLUMNS)
        if new_file:
            writer.writeheader()
        writer.writerow(row)


def setup_logging() -> None:
    """Console + model_output/train.log; call once from an entry point."""
    OUTPUT_DIR.mkdir(exist_ok=True)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s",
                        handlers=[logging.StreamHandler(), logging.FileHandler(OUTPUT_DIR / "train.log")])


def append_metrics(metadata: dict) -> None:
    """Machine-readable metric log: calibration bins are left in metadata.json to keep lines short."""
    OUTPUT_DIR.mkdir(exist_ok=True)
    with open(OUTPUT_DIR / "metrics.jsonl", "a") as f:
        for model, m in metadata["evaluation_metrics"].items():
            f.write(json.dumps({"model_version": metadata["model_version"], "created_at": metadata["created_at"],
                                "snapshot_id": metadata["training_dataset_snapshot_id"], "model": model,
                                "promoted": metadata["promoted"] if model == "xgboost" else False,
                                **{k: v for k, v in m.items() if k != "calibration"}}, default=float) + "\n")


def save(fig, path: Path) -> None:
    fig.tight_layout()
    fig.savefig(path, dpi=120)
    plt.close(fig)


def training_curve(evals_result: dict, best_iteration: int, path: Path) -> None:
    """XGBoost loss per boosting round: train (sample) vs validation, plus validation PR-AUC."""
    fig, (loss, auc) = plt.subplots(1, 2, figsize=(11, 4))
    for name in ("train", "val"):
        loss.plot(evals_result[name]["logloss"], label=name)
    loss.axvline(best_iteration, color="grey", linestyle="--", label=f"best round {best_iteration}")
    loss.set(title="Log loss per boosting round", xlabel="round", ylabel="logloss")
    loss.legend()
    for name in ("train", "val"):
        auc.plot(evals_result[name]["aucpr"], label=name)
    auc.axvline(best_iteration, color="grey", linestyle="--")
    auc.set(title="PR-AUC per boosting round", xlabel="round", ylabel="PR-AUC")
    auc.legend()
    save(fig, path)


def curves(y_true, probabilities: dict, folder: Path) -> None:
    pr, pr_ax = plt.subplots(figsize=(5.5, 4.5))
    roc, roc_ax = plt.subplots(figsize=(5.5, 4.5))
    for name, proba in probabilities.items():
        precision, recall, _ = precision_recall_curve(y_true, proba)
        fpr, tpr, _ = roc_curve(y_true, proba)
        pr_ax.plot(recall, precision, label=name)
        roc_ax.plot(fpr, tpr, label=name)
    pr_ax.set(title="Precision-recall (test)", xlabel="recall", ylabel="precision")
    roc_ax.plot([0, 1], [0, 1], color="grey", linestyle=":")
    roc_ax.set(title="ROC (test)", xlabel="false positive rate", ylabel="true positive rate")
    pr_ax.legend()
    roc_ax.legend()
    save(pr, folder / "pr_curve.png")
    save(roc, folder / "roc_curve.png")


def calibration_plot(results: dict, path: Path) -> None:
    fig, ax = plt.subplots(figsize=(5.5, 4.5))
    ax.plot([0, 1], [0, 1], color="grey", linestyle=":", label="perfect")
    for name in ("logistic_regression", "xgboost"):
        bins = results[name]["calibration"]
        ax.plot([b["mean_predicted"] for b in bins], [b["observed_rate"] for b in bins], marker="o", label=name)
    ax.set(title="Calibration (test)", xlabel="mean predicted probability", ylabel="observed full rate")
    ax.legend()
    save(fig, path)


def history_plot(path: Path) -> None:
    runs = pd.read_csv(OUTPUT_DIR / "runs.csv")
    fig, (pr, roc) = plt.subplots(1, 2, figsize=(11, 4))
    for ax, score, title in ((pr, "pr_auc", "PR-AUC by run"), (roc, "roc_auc", "ROC-AUC by run")):
        for model in MODELS:
            ax.plot(range(len(runs)), runs[f"{model}_{score}"], marker="o", label=model)
        ax.set(title=title, xlabel="run (oldest first)", ylabel=score.replace("_", "-").upper())
        ax.set_xticks(range(len(runs)))
        ax.set_xticklabels([v[-6:] for v in runs["model_version"]], rotation=45, ha="right", fontsize=7)
        ax.legend()
    save(fig, path)


def save_run(metadata: dict, sizes: dict, evals_result: dict, y_test, test_probabilities: dict) -> Path:
    folder = OUTPUT_DIR / metadata["model_version"]
    folder.mkdir(parents=True, exist_ok=True)
    append_run(run_row(metadata, sizes))
    (folder / "metadata.json").write_text(json.dumps(metadata, indent=2, default=float))
    training_curve(evals_result, metadata["hyperparameters"]["num_boost_round"] - 1, folder / "training_curve.png")
    curves(y_test, test_probabilities, folder)
    calibration_plot(metadata["evaluation_metrics"], folder / "calibration.png")
    history_plot(OUTPUT_DIR / "history.png")
    return folder
