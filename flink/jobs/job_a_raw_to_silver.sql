-- Job A: raw station events -> structural + semantic validation -> dedup -> Silver Kafka (Avro) | quarantine.
-- It also validates raw station information (reference data) into the Silver stations topic | quarantine.
-- ${VARS} are filled by flink/submit.sh (envsubst).
SET 'table.local-time-zone' = 'UTC';
SET 'pipeline.name' = 'job-a-raw-to-silver';
SET 'execution.checkpointing.interval' = '${CHECKPOINT_INTERVAL}';
-- Dedup state TTL: a repeated last_reported older than this would be re-emitted. No semicolons in comments: the SQL client splits on them.
SET 'table.exec.state.ttl' = '6 h';

-- Read the value as one string so malformed JSON is quarantined instead of silently skipped.
CREATE TABLE raw_status (
  raw_json STRING,
  proc_time AS PROCTIME()
) WITH (
  'connector' = 'kafka',
  'topic' = '${TOPIC_RAW_STATUS}',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'job-a-raw-to-silver',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'raw'
);

CREATE TABLE quarantine (
  original_event STRING,
  error_type STRING,
  error_code STRING,
  source_topic STRING,
  schema_version STRING,
  system_id STRING,
  station_id STRING,
  failed_at TIMESTAMP(3),
  pipeline_version STRING
) WITH (
  'connector' = 'kafka',
  'topic' = '${TOPIC_QUARANTINE}',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601'
);

-- Column order and nullability mirror schemas/station_observation_v1.avsc (the registered contract).
CREATE TABLE silver_observations (
  system_id STRING NOT NULL,
  city_id STRING NOT NULL,
  country STRING NOT NULL,
  timezone STRING NOT NULL,
  station_id STRING NOT NULL,
  station_key STRING NOT NULL,
  event_time_utc TIMESTAMP(3) NOT NULL,
  num_vehicles_available INT NOT NULL,
  num_docks_available INT NOT NULL,
  num_vehicles_disabled INT,
  num_docks_disabled INT,
  capacity INT,
  is_renting BOOLEAN NOT NULL,
  is_returning BOOLEAN NOT NULL,
  is_installed BOOLEAN,
  capacity_mismatch BOOLEAN NOT NULL,
  is_stale BOOLEAN NOT NULL,
  ingested_at TIMESTAMP(3) NOT NULL,
  processed_at TIMESTAMP(3) NOT NULL,
  schema_version STRING NOT NULL,
  pipeline_version STRING NOT NULL
) WITH (
  'connector' = 'kafka',
  'topic' = '${TOPIC_SILVER}',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'key.format' = 'raw',
  'key.fields' = 'station_key',
  'value.format' = 'avro-confluent',
  'value.avro-confluent.url' = '${SCHEMA_REGISTRY_URL}',
  'value.avro-confluent.subject' = '${TOPIC_SILVER}-value',
  'value.avro-confluent.schema' = '${SCHEMA_STATION_OBSERVATION_V1}',
  'value.fields-include' = 'ALL'
);

-- Station information (reference data): validated here so Silver stations is a trusted table too.
CREATE TABLE raw_info (
  raw_json STRING,
  proc_time AS PROCTIME()
) WITH (
  'connector' = 'kafka',
  'topic' = '${TOPIC_RAW_INFO}',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'job-a-stations',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'raw'
);

CREATE TABLE silver_stations (
  station_key STRING,
  system_id STRING, city_id STRING, country STRING, timezone STRING, station_id STRING,
  name STRING, lat DOUBLE, lon DOUBLE, capacity INT, ingested_at STRING
) WITH (
  'connector' = 'kafka',
  'topic' = '${TOPIC_STATIONS_SILVER}',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'key.format' = 'raw',
  'key.fields' = 'station_key',
  'value.format' = 'json'
);

-- Structural parsing: typed extraction, anything unparseable becomes NULL and is caught below.
CREATE TEMPORARY VIEW parsed AS
SELECT
  raw_json,
  proc_time,
  raw_json IS JSON AS is_json,
  JSON_VALUE(raw_json, '$.system_id') AS system_id,
  JSON_VALUE(raw_json, '$.city_id') AS city_id,
  JSON_VALUE(raw_json, '$.country') AS country,
  JSON_VALUE(raw_json, '$.timezone') AS timezone,
  JSON_VALUE(raw_json, '$.station_id') AS station_id,
  TO_TIMESTAMP(SUBSTR(JSON_VALUE(raw_json, '$.event_time_utc'), 1, 19), 'yyyy-MM-dd''T''HH:mm:ss') AS event_time_utc,
  TO_TIMESTAMP(SUBSTR(JSON_VALUE(raw_json, '$.ingested_at'), 1, 19), 'yyyy-MM-dd''T''HH:mm:ss') AS ingested_at,
  JSON_VALUE(raw_json, '$.num_vehicles_available' RETURNING INT NULL ON ERROR) AS num_vehicles_available,
  JSON_VALUE(raw_json, '$.num_docks_available' RETURNING INT NULL ON ERROR) AS num_docks_available,
  JSON_VALUE(raw_json, '$.num_vehicles_disabled' RETURNING INT NULL ON ERROR) AS num_vehicles_disabled,
  JSON_VALUE(raw_json, '$.num_docks_disabled' RETURNING INT NULL ON ERROR) AS num_docks_disabled,
  JSON_VALUE(raw_json, '$.capacity' RETURNING INT NULL ON ERROR) AS capacity,
  JSON_VALUE(raw_json, '$.is_renting' RETURNING BOOLEAN NULL ON ERROR) AS is_renting,
  JSON_VALUE(raw_json, '$.is_returning' RETURNING BOOLEAN NULL ON ERROR) AS is_returning,
  JSON_VALUE(raw_json, '$.is_installed' RETURNING BOOLEAN NULL ON ERROR) AS is_installed
FROM raw_status;

-- First matching rule wins. SCHEMA_* = structural, SEMANTIC_* = domain rules. NULL = valid.
-- Capacity mismatch is a flag, never a rejection (real GBFS capacity data is inconsistent).
CREATE TEMPORARY VIEW validated AS
SELECT *,
  CASE
    WHEN NOT is_json THEN 'SCHEMA_INVALID_JSON'
    WHEN system_id IS NULL OR city_id IS NULL OR station_id IS NULL OR country IS NULL OR timezone IS NULL THEN 'SCHEMA_MISSING_ID'
    WHEN event_time_utc IS NULL THEN 'SCHEMA_INVALID_EVENT_TIME'
    WHEN ingested_at IS NULL THEN 'SCHEMA_INVALID_INGESTED_AT'
    WHEN num_docks_available IS NULL THEN 'SCHEMA_INVALID_NUM_DOCKS_AVAILABLE'
    WHEN num_vehicles_available IS NULL THEN 'SCHEMA_INVALID_NUM_VEHICLES_AVAILABLE'
    WHEN is_renting IS NULL OR is_returning IS NULL THEN 'SCHEMA_INVALID_OPERATIONAL_FLAG'
    WHEN TRIM(system_id) = '' OR TRIM(station_id) = '' THEN 'SEMANTIC_EMPTY_ID'
    WHEN num_docks_available < 0 THEN 'SEMANTIC_NEGATIVE_DOCKS'
    WHEN num_vehicles_available < 0 THEN 'SEMANTIC_NEGATIVE_VEHICLES'
    WHEN capacity < 0 THEN 'SEMANTIC_NEGATIVE_CAPACITY'
    WHEN event_time_utc > ingested_at + INTERVAL '${FUTURE_TOLERANCE_MINUTES}' MINUTE THEN 'SEMANTIC_EVENT_TIME_IN_FUTURE'
  END AS error_code
FROM parsed;

-- Dedup: GBFS repeats the same last_reported on every poll until the station changes. Keep the first copy.
CREATE TEMPORARY VIEW deduplicated AS
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY system_id, station_id, event_time_utc ORDER BY proc_time ASC) AS rn
  FROM validated
  WHERE error_code IS NULL
) WHERE rn = 1;

CREATE TEMPORARY VIEW parsed_info AS
SELECT
  raw_json,
  proc_time,
  raw_json IS JSON AS is_json,
  JSON_VALUE(raw_json, '$.system_id') AS system_id,
  JSON_VALUE(raw_json, '$.city_id') AS city_id,
  JSON_VALUE(raw_json, '$.country') AS country,
  JSON_VALUE(raw_json, '$.timezone') AS timezone,
  JSON_VALUE(raw_json, '$.station_id') AS station_id,
  JSON_VALUE(raw_json, '$.name') AS name,
  JSON_VALUE(raw_json, '$.lat' RETURNING DOUBLE NULL ON ERROR) AS lat,
  JSON_VALUE(raw_json, '$.lon' RETURNING DOUBLE NULL ON ERROR) AS lon,
  JSON_VALUE(raw_json, '$.capacity' RETURNING INT NULL ON ERROR) AS capacity,
  JSON_VALUE(raw_json, '$.ingested_at') AS ingested_at
FROM raw_info;

-- The Lyon feed has a nameless placeholder station at lat/lon 0,0. It is quarantined, not shown or modelled.
CREATE TEMPORARY VIEW validated_info AS
SELECT *,
  CASE
    WHEN NOT is_json THEN 'SCHEMA_INVALID_JSON'
    WHEN system_id IS NULL OR city_id IS NULL OR station_id IS NULL THEN 'SCHEMA_MISSING_ID'
    WHEN lat IS NULL OR lon IS NULL THEN 'SCHEMA_INVALID_LOCATION'
    WHEN TRIM(system_id) = '' OR TRIM(station_id) = '' THEN 'SEMANTIC_EMPTY_ID'
    WHEN lat < -90 OR lat > 90 OR lon < -180 OR lon > 180 OR (lat = 0 AND lon = 0) THEN 'SEMANTIC_INVALID_LOCATION'
    WHEN capacity < 0 THEN 'SEMANTIC_NEGATIVE_CAPACITY'
  END AS error_code
FROM parsed_info;

-- The bridge re-publishes the latest station snapshot whenever it restarts: keep one row per station and snapshot.
CREATE TEMPORARY VIEW deduplicated_info AS
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY system_id, station_id, ingested_at ORDER BY proc_time ASC) AS rn
  FROM validated_info
  WHERE error_code IS NULL
) WHERE rn = 1;

EXECUTE STATEMENT SET
BEGIN

INSERT INTO quarantine
SELECT
  raw_json,
  CASE WHEN error_code LIKE 'SCHEMA%' THEN 'SCHEMA' ELSE 'SEMANTIC' END,
  error_code,
  '${TOPIC_RAW_STATUS}',
  'raw_station_status_v1',
  system_id,
  station_id,
  CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)),
  '${PIPELINE_VERSION}'
FROM validated
WHERE error_code IS NOT NULL;

INSERT INTO silver_observations
SELECT
  system_id, city_id, country, timezone, station_id,
  system_id || ':' || station_id,
  event_time_utc,
  num_vehicles_available, num_docks_available, num_vehicles_disabled, num_docks_disabled, capacity,
  is_renting, is_returning, is_installed,
  COALESCE(capacity IS NOT NULL AND num_docks_available + num_vehicles_available > capacity, FALSE),
  TIMESTAMPDIFF(MINUTE, event_time_utc, ingested_at) > ${STALE_AFTER_MINUTES},
  ingested_at,
  CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)),
  'station_observation_v1',
  '${PIPELINE_VERSION}'
FROM deduplicated;

INSERT INTO quarantine
SELECT
  raw_json,
  CASE WHEN error_code LIKE 'SCHEMA%' THEN 'SCHEMA' ELSE 'SEMANTIC' END,
  error_code,
  '${TOPIC_RAW_INFO}',
  'raw_station_information_v1',
  system_id,
  station_id,
  CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)),
  '${PIPELINE_VERSION}'
FROM validated_info
WHERE error_code IS NOT NULL;

INSERT INTO silver_stations
SELECT system_id || ':' || station_id, system_id, city_id, country, timezone, station_id,
       name, lat, lon, capacity, ingested_at
FROM deduplicated_info;

END;
