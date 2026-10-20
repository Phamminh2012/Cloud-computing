-- Job C: Kafka data products -> Iceberg Silver/Gold tables (commits on each checkpoint).
-- Catalog is REST locally and Glue on AWS: only ${ICEBERG_CATALOG_PROPS} changes.
SET 'table.local-time-zone' = 'UTC';
SET 'pipeline.name' = 'job-c-lakehouse-sinks';
SET 'execution.checkpointing.interval' = '${ICEBERG_COMMIT_INTERVAL}';

CREATE CATALOG lakehouse WITH (
  'type' = 'iceberg',
  'warehouse' = '${ICEBERG_WAREHOUSE}',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  ${ICEBERG_CATALOG_PROPS}
);

CREATE DATABASE IF NOT EXISTS lakehouse.silver;
CREATE DATABASE IF NOT EXISTS lakehouse.gold;

CREATE TABLE IF NOT EXISTS lakehouse.silver.station_observations (
  system_id STRING, city_id STRING, country STRING, timezone STRING, station_id STRING, station_key STRING,
  event_time_utc TIMESTAMP(3), num_vehicles_available INT, num_docks_available INT,
  num_vehicles_disabled INT, num_docks_disabled INT, capacity INT,
  is_renting BOOLEAN, is_returning BOOLEAN, is_installed BOOLEAN,
  capacity_mismatch BOOLEAN, is_stale BOOLEAN, ingested_at TIMESTAMP(3), processed_at TIMESTAMP(3),
  schema_version STRING, pipeline_version STRING,
  event_date DATE
) PARTITIONED BY (event_date) WITH ('format-version' = '2');

CREATE TABLE IF NOT EXISTS lakehouse.silver.stations (
  system_id STRING, city_id STRING, country STRING, timezone STRING, station_id STRING,
  name STRING, lat DOUBLE, lon DOUBLE, capacity INT, ingested_at TIMESTAMP(3),
  ingest_date DATE
) PARTITIONED BY (ingest_date) WITH ('format-version' = '2');

CREATE TABLE IF NOT EXISTS lakehouse.gold.station_features (
  system_id STRING, station_id STRING, station_key STRING, event_time_utc TIMESTAMP(3),
  num_docks_available INT, num_vehicles_available INT, capacity INT, occupancy_ratio DOUBLE, docks_ratio DOUBLE,
  docks_lag_15m INT, docks_lag_30m INT, delta_docks_15m INT, delta_docks_30m INT,
  mean_docks_60m DOUBLE, min_docks_60m INT, max_docks_60m INT, std_docks_60m DOUBLE,
  local_hour INT, local_day_of_week INT, is_weekend BOOLEAN, sin_hour DOUBLE, cos_hour DOUBLE,
  is_installed BOOLEAN, is_renting BOOLEAN, is_returning BOOLEAN, is_stale BOOLEAN,
  feature_version STRING, processed_at TIMESTAMP(3),
  event_date DATE
) PARTITIONED BY (event_date) WITH ('format-version' = '2');

CREATE TABLE IF NOT EXISTS lakehouse.gold.predictions (
  system_id STRING, station_id STRING, station_key STRING,
  prediction_time TIMESTAMP(3), forecast_time TIMESTAMP(3), forecast_horizon_minutes INT,
  current_docks_available INT, capacity INT, full_probability DOUBLE, is_operational BOOLEAN,
  model_version STRING, feature_version STRING, predicted_at TIMESTAMP(3),
  prediction_date DATE
) PARTITIONED BY (prediction_date) WITH ('format-version' = '2');

-- Kafka sources in the default catalog. Avro is decoded via the registry (writer schema id travels with each message).
CREATE TABLE silver_src (
  system_id STRING, city_id STRING, country STRING, timezone STRING, station_id STRING, station_key STRING,
  event_time_utc TIMESTAMP(3), num_vehicles_available INT, num_docks_available INT,
  num_vehicles_disabled INT, num_docks_disabled INT, capacity INT,
  is_renting BOOLEAN, is_returning BOOLEAN, is_installed BOOLEAN,
  capacity_mismatch BOOLEAN, is_stale BOOLEAN, ingested_at TIMESTAMP(3), processed_at TIMESTAMP(3),
  schema_version STRING, pipeline_version STRING
) WITH (
  'connector' = 'kafka', 'topic' = '${TOPIC_SILVER}', 'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'job-c-silver', 'scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'avro-confluent', 'avro-confluent.url' = '${SCHEMA_REGISTRY_URL}'
);

CREATE TABLE features_src (
  system_id STRING, station_id STRING, station_key STRING, event_time_utc TIMESTAMP(3),
  num_docks_available INT, num_vehicles_available INT, capacity INT, occupancy_ratio DOUBLE, docks_ratio DOUBLE,
  docks_lag_15m INT, docks_lag_30m INT, delta_docks_15m INT, delta_docks_30m INT,
  mean_docks_60m DOUBLE, min_docks_60m INT, max_docks_60m INT, std_docks_60m DOUBLE,
  local_hour INT, local_day_of_week INT, is_weekend BOOLEAN, sin_hour DOUBLE, cos_hour DOUBLE,
  is_installed BOOLEAN, is_renting BOOLEAN, is_returning BOOLEAN, is_stale BOOLEAN,
  feature_version STRING, processed_at TIMESTAMP(3)
) WITH (
  'connector' = 'kafka', 'topic' = '${TOPIC_FEATURES}', 'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'job-c-features', 'scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'avro-confluent', 'avro-confluent.url' = '${SCHEMA_REGISTRY_URL}'
);

CREATE TABLE predictions_src (
  system_id STRING, station_id STRING, station_key STRING,
  prediction_time TIMESTAMP(3), forecast_time TIMESTAMP(3), forecast_horizon_minutes INT,
  current_docks_available INT, capacity INT, full_probability DOUBLE, is_operational BOOLEAN,
  model_version STRING, feature_version STRING, predicted_at TIMESTAMP(3)
) WITH (
  'connector' = 'kafka', 'topic' = '${TOPIC_PREDICTIONS}', 'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'job-c-predictions', 'scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'avro-confluent', 'avro-confluent.url' = '${SCHEMA_REGISTRY_URL}'
);

CREATE TABLE station_info_src (
  system_id STRING, city_id STRING, country STRING, timezone STRING, station_id STRING,
  name STRING, lat DOUBLE, lon DOUBLE, capacity INT, ingested_at STRING
) WITH (
  'connector' = 'kafka', 'topic' = '${TOPIC_STATIONS_SILVER}', 'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'job-c-stations', 'scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'json'
);

EXECUTE STATEMENT SET
BEGIN
INSERT INTO lakehouse.silver.station_observations
  SELECT system_id, city_id, country, timezone, station_id, station_key, event_time_utc,
         num_vehicles_available, num_docks_available, num_vehicles_disabled, num_docks_disabled, capacity,
         is_renting, is_returning, is_installed, capacity_mismatch, is_stale, ingested_at, processed_at,
         schema_version, pipeline_version, CAST(event_time_utc AS DATE)
  FROM silver_src;

INSERT INTO lakehouse.silver.stations
  SELECT system_id, city_id, country, timezone, station_id, name, lat, lon, capacity,
         TO_TIMESTAMP(SUBSTR(ingested_at, 1, 19), 'yyyy-MM-dd''T''HH:mm:ss'),
         CAST(TO_TIMESTAMP(SUBSTR(ingested_at, 1, 19), 'yyyy-MM-dd''T''HH:mm:ss') AS DATE)
  FROM station_info_src;

INSERT INTO lakehouse.gold.station_features
  SELECT system_id, station_id, station_key, event_time_utc,
         num_docks_available, num_vehicles_available, capacity, occupancy_ratio, docks_ratio,
         docks_lag_15m, docks_lag_30m, delta_docks_15m, delta_docks_30m,
         mean_docks_60m, min_docks_60m, max_docks_60m, std_docks_60m,
         local_hour, local_day_of_week, is_weekend, sin_hour, cos_hour,
         is_installed, is_renting, is_returning, is_stale, feature_version, processed_at,
         CAST(event_time_utc AS DATE)
  FROM features_src;

INSERT INTO lakehouse.gold.predictions
  SELECT system_id, station_id, station_key, prediction_time, forecast_time, forecast_horizon_minutes,
         current_docks_available, capacity, full_probability, is_operational,
         model_version, feature_version, predicted_at, CAST(prediction_time AS DATE)
  FROM predictions_src;
END;
