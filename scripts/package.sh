#!/usr/bin/env bash
# Build deploy artifacts: dist/lambda.zip (collector + API Lambdas) and dist/repo.tar.gz (session box).
set -euo pipefail
cd "$(dirname "$0")/.."
rm -rf dist && mkdir -p dist
zip -qr dist/lambda.zip collector bridge serving features -x '*/__pycache__/*' '*/test_*'
tar --exclude venv --exclude dist --exclude gbfs_output --exclude '__pycache__' --exclude '.terraform*' \
    --exclude 'infra' -czf dist/repo.tar.gz .
ls -lh dist
