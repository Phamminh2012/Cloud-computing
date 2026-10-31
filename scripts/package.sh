#!/usr/bin/env bash
# Build deploy artifacts: dist/lambda.zip (collector + API, no dependencies) and
# dist/processor.zip (processor + xgboost/numpy built for Lambda arm64).
set -euo pipefail
cd "$(dirname "$0")/.."
rm -rf dist && mkdir -p dist/pkg
zip -qr dist/lambda.zip collector processor serving features -x '*/__pycache__/*' '*/test_*'
pip install -q --target dist/pkg --platform manylinux2014_aarch64 --only-binary=:all: --python-version 3.12 \
    --implementation cp xgboost-cpu numpy
cp -r collector processor features dist/pkg/
(cd dist/pkg && zip -qr ../processor.zip . -x '*/__pycache__/*' '*/test_*' '*.dist-info/*')
du -sm dist/pkg | awk '{print "processor unzipped: " $1 " MB (Lambda limit 250)"}'
rm -rf dist/pkg
ls -lh dist
