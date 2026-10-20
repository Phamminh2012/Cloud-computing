#!/usr/bin/env bash
# Submit Flink jobs A (raw->silver), B (features), C (lakehouse sinks) to the session cluster.
# Same script locally and on the AWS session box; only env vars differ.
set -euo pipefail
cd /opt/pipeline/jobs

required=(KAFKA_BOOTSTRAP SCHEMA_REGISTRY_URL TOPIC_RAW_STATUS TOPIC_RAW_INFO TOPIC_SILVER TOPIC_STATIONS_SILVER TOPIC_FEATURES
          TOPIC_PREDICTIONS TOPIC_QUARANTINE PIPELINE_VERSION CHECKPOINT_INTERVAL STALE_AFTER_MINUTES
          FUTURE_TOLERANCE_MINUTES ICEBERG_WAREHOUSE ICEBERG_CATALOG_PROPS ICEBERG_COMMIT_INTERVAL FLINK_REST)
for v in "${required[@]}"; do [[ -n "${!v:-}" ]] || { echo "missing env $v" >&2; exit 1; }; done

export SCHEMA_STATION_OBSERVATION_V1
SCHEMA_STATION_OBSERVATION_V1=$(python3 -c 'import json; print(json.dumps(json.load(open("../schemas/station_observation_v1.avsc"))))')

until wget -qO- "http://$FLINK_REST/overview" >/dev/null 2>&1; do echo "waiting for jobmanager"; sleep 2; done
is_running() {  # idempotent re-runs: skip jobs that are up or on their way (a RESTARTING job must not be duplicated)
  wget -qO- "http://$FLINK_REST/jobs/overview" | python3 -c \
    'import json,sys; sys.exit(0 if any(j["name"]==sys.argv[1] and j["state"] in ("RUNNING","RESTARTING","CREATED","INITIALIZING","RECONCILING") for j in json.load(sys.stdin)["jobs"]) else 1)' "$1"
}

submit_sql() {
  if is_running "$2"; then echo "$2 already running"; return; fi
  envsubst < "$1" > "/tmp/$1"
  /opt/flink/bin/sql-client.sh -Drest.address="${FLINK_REST%:*}" -Drest.port="${FLINK_REST#*:}" -f "/tmp/$1"
}

submit_sql job_a_raw_to_silver.sql job-a-raw-to-silver
if is_running job-b-silver-to-features; then echo "job-b already running"
else /opt/flink/bin/flink run -d -m "$FLINK_REST" -py job_b_features.py -pyexec python3; fi
submit_sql job_c_lakehouse_sinks.sql job-c-lakehouse-sinks
