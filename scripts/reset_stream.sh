#!/usr/bin/env bash
# Rebuild all local streaming state from Bronze (the same thing every AWS session does on a fresh box).
# Use after changing Flink job logic, or after restarting Flink without a savepoint (Job B state is lost).
# Keeps Bronze, models and gold.training_dataset. DELETES Kafka data and the streaming Iceberg tables.
set -euo pipefail
cd "$(dirname "$0")/.."

for jid in $(curl -s localhost:8082/jobs/overview | python3 -c \
  "import json,sys; print(' '.join(j['jid'] for j in json.load(sys.stdin)['jobs'] if j['state'] == 'RUNNING'))"); do
  curl -s -X PATCH "localhost:8082/jobs/$jid?mode=cancel" >/dev/null
done
docker compose stop bronze-bridge prediction-worker
docker compose rm -sf kafka schema-registry
docker volume rm -f "${COMPOSE_PROJECT_NAME:-datastreamcloud}_kafka-data" >/dev/null
for t in silver/tables/station_observations silver/tables/stations gold/tables/station_features gold/tables/predictions; do
  curl -s -o /dev/null -X DELETE "localhost:8181/v1/namespaces/$t?purgeRequested=true"
done
docker compose run --rm --no-deps --entrypoint aws s3-init --endpoint-url http://s3:9000 \
  s3 rm s3://lakehouse/bridge/checkpoint/ --recursive
docker compose up -d
echo "replaying from Bronze; flink-submit resubmits jobs A, B, C"
