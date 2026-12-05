#!/usr/bin/env bash
# Retrain the published model (xgb-20261014152311, test PR-AUC 0.84678) from a clean clone and compare.
#   scripts/reproduce_training.sh
# Needs: Docker, Python 3.14 (PYTHON=/path/to/python3.14 to choose one), internet (~25 MB of history).
# Runs its own throwaway stack (compose project velov-repro, ports 19000/18181), so a local dev stack is untouched.
# Writes only under .repro/ (venv, model_output). KEEP_STACK=1 leaves the containers and volumes up afterwards.
set -euo pipefail
cd "$(dirname "$0")/.."

PUBLISHED=model_output/xgb-20261014152311/metadata.json
MONTHS=2025-09:2026-09    # the months behind $PUBLISHED (training_start 2025-09-01 .. test_end 2026-09-30)
TOLERANCE=${TOLERANCE:-0.001}  # max |PR-AUC difference|
PYTHON=${PYTHON:-python3.14}
export COMPOSE_PROJECT_NAME=velov-repro S3_PORT=19000 S3_BROWSER_PORT=18888 ICEBERG_REST_PORT=18181

# 1. Python environment: the exact package versions that trained the model.
if [ ! -x .repro/venv/bin/python ]; then
  "$PYTHON" -m venv .repro/venv
  .repro/venv/bin/pip install -q -r requirements-ml.lock
fi
.repro/venv/bin/python -c 'import sys; v = sys.version_info[:2]; v == (3, 14) or print(f"WARNING: Python {v[0]}.{v[1]}, the model was trained on 3.14")'

# 2. Storage + Iceberg catalog only (no collector/processor/api).
cleanup() { [ "${KEEP_STACK:-0}" = 1 ] || docker compose down -v >/dev/null 2>&1; }
trap cleanup EXIT
docker compose up -d --build --wait s3 catalog-db iceberg-rest
docker compose up s3-init >/dev/null  # creates the lakehouse bucket, then exits
until curl -sf "http://localhost:$ICEBERG_REST_PORT/v1/config" >/dev/null; do sleep 1; done

# 3. Same pipeline as scripts/retrain_monthly.sh, pinned to the published months. Host config from .env.example.
set -a; . ./.env.example; set +a
export S3_ENDPOINT_URL=http://localhost:$S3_PORT ICEBERG_REST_URI=http://localhost:$ICEBERG_REST_PORT \
       MODEL_OUTPUT_DIR=.repro/model_output RETRAIN_FORCE=1
rm -rf .repro/model_output
.repro/venv/bin/python -m ml.history --months "$MONTHS"        # fails if a month's sha256 changed upstream
.repro/venv/bin/python -m ml.build_dataset --source history --months "$MONTHS"
.repro/venv/bin/python -m ml.train --force

# 4. Compare with the published run.
.repro/venv/bin/python - "$PUBLISHED" "$TOLERANCE" <<'EOF'
import glob, json, sys
published = json.load(open(sys.argv[1]))
ours = json.load(open(sorted(glob.glob(".repro/model_output/xgb-*/metadata.json"))[-1]))
rows = [("test PR-AUC", lambda m: m["evaluation_metrics"]["xgboost"]["pr_auc"]),
        ("test ROC-AUC", lambda m: m["evaluation_metrics"]["xgboost"]["roc_auc"]),
        ("val PR-AUC", lambda m: m["evaluation_metrics"]["xgboost"]["val_pr_auc"]),
        ("threshold", lambda m: m["evaluation_metrics"]["xgboost"]["threshold"]),
        ("trees", lambda m: m["hyperparameters"]["num_boost_round"]),
        ("test rows", lambda m: m["evaluation_metrics"]["xgboost"]["n"]),
        ("training_start", lambda m: m["training_start"]), ("training_end", lambda m: m["training_end"]),
        ("validation_end", lambda m: m["validation_end"]), ("test_end", lambda m: m["test_end"]),
        ("logreg test PR-AUC", lambda m: m["evaluation_metrics"]["logistic_regression"]["pr_auc"]),
        ("persistence test PR-AUC", lambda m: m["evaluation_metrics"]["persistence"]["pr_auc"])]
fmt = lambda v: f"{v:.5f}" if isinstance(v, float) else str(v)
print(f"\n{'':24s} {'published ' + published['model_version']:>32s} {'reproduced ' + ours['model_version']:>32s}")
for name, get in rows:
    print(f"{name:24s} {fmt(get(published)):>32s} {fmt(get(ours)):>32s}{'' if get(published) == get(ours) else '  *'}")
diff = abs(rows[0][1](ours) - rows[0][1](published))
print(f"\n|test PR-AUC difference| = {diff:.2e} (tolerance {sys.argv[2]})")
sys.exit(0 if diff <= float(sys.argv[2]) else "NOT REPRODUCED")
EOF
