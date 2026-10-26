#!/usr/bin/env bash
# Monthly retrain on the whole history in S3, up to the last completed month. Run from the project root (needs the local stack up).
# Safe to run again and again:
#   - one run at a time (lock), a second run exits at once
#   - history: months already in S3 are not downloaded again
#   - build_dataset: skipped when the inputs (month files, feature version, horizon) are unchanged
#   - train: skipped when the dataset snapshot already has a model
#   - the worker restarts only when the production model changed
# RETRAIN_FORCE=1 scripts/retrain_monthly.sh  rebuilds and retrains anyway (for example after editing feature or label code).
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a

lock=/tmp/gbfs-retrain.lock
if ! mkdir "$lock" 2>/dev/null; then
  if kill -0 "$(cat "$lock/pid" 2>/dev/null)" 2>/dev/null; then echo "retrain already running (pid $(cat "$lock/pid")): exiting"; exit 0; fi
  rm -rf "$lock" && mkdir "$lock"  # the previous run died without cleaning up
fi
echo $$ > "$lock/pid"
trap 'rm -rf "$lock"' EXIT

production() { venv/bin/python -c "
import json
from collector.collector import BRONZE_BUCKET, s3_client
try: print(json.loads(s3_client().get_object(Bucket=BRONZE_BUCKET, Key='models/production.json')['Body'].read())['model_version'])
except Exception: print('none')"; }

range="${HISTORY_START:-2025-09}:latest"
before=$(production)
venv/bin/python -m ml.history --months "$range"
venv/bin/python -m ml.build_dataset --source history --months "$range"
venv/bin/python -m ml.train
if [ "$(production)" != "$before" ]; then
  echo "production model changed: $before -> $(production)"
  docker compose restart prediction-worker
else
  echo "production model unchanged ($before): worker not restarted"
fi
