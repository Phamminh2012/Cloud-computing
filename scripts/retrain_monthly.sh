#!/usr/bin/env bash
# Monthly retrain on the whole history in S3, up to the last completed month. Run from the project root (needs the local stack up).
# Promotion is decided by ml/train.py. The worker loads the model at startup, hence the restart.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
range="${HISTORY_START:-2025-09}:latest"
venv/bin/python -m ml.history --months "$range"
venv/bin/python -m ml.build_dataset --source history --months "$range"
venv/bin/python -m ml.train
docker compose restart prediction-worker
