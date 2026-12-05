#!/usr/bin/env bash
# Build dist/processor.zip for the processor Lambda (runtime python3.12, arm64: see
# aws_lambda_function.processor in infra/base/main.tf), reproducibly:
#   - builds inside the official Lambda base image, pinned by digest, so pip sees the real runtime
#   - every dependency is pinned (--no-deps: nothing is resolved at build time)
#   - no .pyc files, sorted entries, fixed timestamps and permissions -> same bytes, same sha256
# Needs only Docker. Usage: scripts/build_processor.sh
set -euo pipefail
cd "$(dirname "$0")/.."

IMAGE="public.ecr.aws/lambda/python:3.12@sha256:b327a528f50b83d3f53d7a6179de586e6439893dba7647c10746aade8cfff4c9"
# xgboost must match the version that saved the model (models/*/model.json says "version":[3,4,1]).
# scipy is required: xgboost/core.py imports scipy.sparse at import time.
PINS="xgboost-cpu==3.4.1 numpy==2.5.5 scipy==1.18.1"
LIMIT_MB=250  # Lambda limit for the unzipped deployment package

mkdir -p dist
rm -f dist/processor.zip
docker run --rm --platform linux/arm64 --entrypoint bash \
    -v "$PWD:/src:ro" -v "$PWD/dist:/out" -e PINS="$PINS" -e LIMIT_MB="$LIMIT_MB" "$IMAGE" -c '
set -euo pipefail
pip install --quiet --disable-pip-version-check --root-user-action=ignore --no-cache-dir --no-compile --no-deps \
    --only-binary=:all: --target /tmp/pkg $PINS
for d in collector processor features; do cp -r "/src/$d" /tmp/pkg/; done
python - <<"PY"
import os, zipfile
root, entries, size = "/tmp/pkg", [], 0
for dirpath, dirnames, filenames in os.walk(root):
    dirnames[:] = sorted(d for d in dirnames if d != "__pycache__" and not d.endswith(".dist-info"))
    for name in sorted(filenames):
        if name.endswith(".pyc") or (name.startswith("test_") and name.endswith(".py")):
            continue
        path = os.path.join(dirpath, name)
        entries.append((os.path.relpath(path, root), path))
        size += os.path.getsize(path)
with zipfile.ZipFile("/out/processor.zip", "w", zipfile.ZIP_DEFLATED, compresslevel=9) as z:
    for arc, path in entries:
        info = zipfile.ZipInfo(arc, date_time=(2020, 1, 1, 0, 0, 0))
        info.compress_type = zipfile.ZIP_DEFLATED
        info.external_attr = (0o755 if os.access(path, os.X_OK) else 0o644) << 16
        with open(path, "rb") as f:
            z.writestr(info, f.read(), compresslevel=9)
mb, limit = size / 2**20, int(os.environ["LIMIT_MB"])
print(f"files: {len(entries)}  unzipped: {mb:.1f} MB (limit {limit} MB)")
if mb > limit:
    raise SystemExit("too big for a zip package: build a container image (package_type = Image) instead")
PY
'
echo "zipped: $(du -h dist/processor.zip | cut -f1)  sha256: $( (sha256sum dist/processor.zip 2>/dev/null || shasum -a 256 dist/processor.zip) | cut -d" " -f1)"
