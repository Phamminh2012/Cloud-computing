# Model Training

How to retrain the model, rebuild the published one, and deploy a retrained model. The overview is in the main [README](../README.md).

## 1. Retrain

Retrain with a single command on historical or collected data:
```bash
python -m ml.cli retrain                     # automated import -> dataset -> train -> promote
python -m ml.cli retrain --force             # rebuild and retrain everything
python -m ml.cli config                      # display active hyperparameter config
```

* **Configuration:** [`config/model.json`](../config/model.json) defines XGBoost hyperparameters (depth 6, eta 0.1, logloss early stopping), chronological train/val/test splits, and automated promotion thresholds (`min_pr_auc: 0.3`).
* **Evaluation Artifacts:** Each run saves ROC, PR, calibration, and training curves into `model_output/<version>/`, logging metrics to `model_output/metrics.jsonl`.

## 2. Reproduce the published model

From a clean clone (needs Docker, Python 3.14 and internet):
```bash
scripts/reproduce_training.sh
```
It starts a throwaway SeaweedFS + Iceberg stack (compose project `velov-repro`, ports 19000/18181, removed at the end), installs the exact training environment from `requirements-ml.lock` into `.repro/venv`, imports the months 2025-09..2026-09, rebuilds the dataset, trains, and prints the metrics next to [`xgb-20261014152311`](../model_output/xgb-20261014152311/metadata.json). It exits non-zero if test PR-AUC differs by more than 0.001.

* **Data:** each history month is checked against [`config/history_sha256.json`](../config/history_sha256.json); if the archive republishes a pinned month, `ml.history` stops (`HISTORY_ALLOW_CHANGED=1` downgrades that to a warning).
* **Seed:** `xgboost.seed` (0) in `config/model.json`, also used for the train-curve sample. `tree_method: hist` is multithreaded; float sums can differ in the last bits across CPUs or thread counts. To rule that out, add `"nthread": 1` to `xgboost.params` (slower).

---

## 3. Deploy a retrained model

After a retraining on the local stack (README, section 4, Option B), copy the model from the local store to the AWS bucket:
```bash
AWS_ACCESS_KEY_ID=local AWS_SECRET_ACCESS_KEY=local \
  aws s3 cp s3://lakehouse/models ./models --recursive --endpoint-url http://localhost:9000
aws s3 cp ./models s3://<bucket>/models --recursive
```
The processor needs `models/production.json` and `models/<version>/model.json`. `scripts/build_processor.sh` builds the same `processor.zip` inside the official Lambda image (needs Docker, byte-for-byte reproducible), and `scripts/test_processor_local.py` runs that package offline on a real snapshot.
