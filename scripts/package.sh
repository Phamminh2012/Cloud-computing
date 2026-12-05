#!/usr/bin/env bash
# Build deploy artifacts: dist/lambda.zip (collector + API, no dependencies) and
# dist/processor.zip (processor + xgboost/numpy/scipy wheels for Lambda arm64). Needs only pip.
# scripts/build_processor.sh builds the same processor.zip inside the Lambda base image (needs Docker, byte-reproducible).
set -euo pipefail
cd "$(dirname "$0")/.."
rm -rf dist && mkdir -p dist/pkg
zip -qr dist/lambda.zip collector processor serving features -x '*/__pycache__/*' '*/test_*'
# Same pinned versions as scripts/build_processor.sh; xgboost must match the version that saved the model.
pip install -q --no-deps --no-compile --target dist/pkg --platform manylinux_2_28_aarch64 --platform manylinux2014_aarch64 \
    --only-binary=:all: --python-version 3.12 --implementation cp xgboost-cpu==3.4.1 numpy==2.5.5 scipy==1.18.1
cp -r collector processor features dist/pkg/
(cd dist/pkg && zip -qr ../processor.zip . -x '*/__pycache__/*' '*/test_*' '*.dist-info/*')
du -sm dist/pkg | awk '{print "processor unzipped: " $1 " MB (Lambda limit 250)"}'
rm -rf dist/pkg
ls -lh dist
