"""Job B: Silver observations -> keyed station state -> features (Kafka, Avro).

Feature math lives in features/station_features.py (shared with offline training); this file is only wiring.
Config comes from env vars (see flink/submit.sh).

Heartbeats: Silver is change-only (GBFS last_reported moves only when a station changes), so a quiet
station would keep a features row from hours ago. Every HEARTBEAT_MINUTES of event time, each station
re-emits features for its last known value at the current time (the same step-function semantics the
features use). Event time for the heartbeat clock is the snapshot ingested_at, so replays are deterministic.
"""
import json
import os
from datetime import datetime, timezone

from pyflink.common import Row
from pyflink.common.typeinfo import Types
from pyflink.datastream import KeyedProcessFunction, RuntimeContext, StreamExecutionEnvironment
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.table import StreamTableEnvironment

from features.station_features import update

ENV = os.environ
FEATURE_SCHEMA = json.load(open(ENV.get("FEATURE_SCHEMA_PATH", "/opt/pipeline/schemas/station_feature_v1.avsc")))


def avro_columns(schema: dict) -> list: # flink type
    """[(name, sql_type, type_info)] from the Avro contract, so the Flink table cannot drift from it."""
    columns = []
    for field in schema["fields"]:
        avro_type = field["type"]
        nullable = isinstance(avro_type, list)
        avro_type = avro_type[1] if nullable else avro_type
        if isinstance(avro_type, dict):  # long + timestamp-millis
            sql, info = "TIMESTAMP(3)", Types.SQL_TIMESTAMP()
        else:
            sql, info = {"string": ("STRING", Types.STRING()), "int": ("INT", Types.INT()),
                         "double": ("DOUBLE", Types.DOUBLE()), "boolean": ("BOOLEAN", Types.BOOLEAN())}[avro_type]
        columns.append((field["name"], sql if nullable else f"{sql} NOT NULL", info))
    return columns


FEATURE_COLUMNS = avro_columns(FEATURE_SCHEMA)
FEATURE_ROW_TYPE = Types.ROW_NAMED([n for n, _, _ in FEATURE_COLUMNS], [i for _, _, i in FEATURE_COLUMNS])
HEARTBEAT_MS = int(ENV.get("HEARTBEAT_MINUTES", "5")) * 60_000
WATERMARK_DELAY_MINUTES = int(ENV.get("WATERMARK_DELAY_MINUTES", "5"))


def to_utc(naive: datetime) -> datetime:
    return naive.replace(tzinfo=timezone.utc)  # Flink TIMESTAMP values arrive naive, in UTC


class StationFeatures(KeyedProcessFunction):
    def open(self, runtime_context: RuntimeContext):
        self.history = runtime_context.get_state(ValueStateDescriptor("history", Types.PICKLED_BYTE_ARRAY()))
        self.last_obs = runtime_context.get_state(ValueStateDescriptor("last_obs", Types.PICKLED_BYTE_ARRAY()))
        self.reordered = runtime_context.get_metrics_group().counter("out_of_order_observations")

    def emit(self, obs: dict):
        history = self.history.value() or []
        if history and obs["event_time_utc"].timestamp() <= history[-1][0]:
            # A real change reported before the last heartbeat: it is newer information than the carried-forward
            # value, so apply it just after the heartbeat instead of dropping it.
            self.reordered.inc()
            obs = {**obs, "event_time_utc": datetime.fromtimestamp(history[-1][0] + 1, tz=timezone.utc)}
        history, features = update(history, obs, obs["timezone"])
        self.history.update(history)
        features.update(station_key=obs["station_key"], is_stale=obs["is_stale"],
                        event_time_utc=obs["event_time_utc"].replace(tzinfo=None),
                        processed_at=datetime.now(timezone.utc).replace(tzinfo=None))
        return Row(**{name: features[name] for name, _, _ in FEATURE_COLUMNS})

    def process_element(self, row, ctx):
        obs = row.as_dict()
        obs["event_time_utc"] = to_utc(obs["event_time_utc"])
        self.last_obs.update(obs)
        yield self.emit(obs)
        ctx.timer_service().register_event_time_timer((ctx.timestamp() // HEARTBEAT_MS + 1) * HEARTBEAT_MS)

    def on_timer(self, timestamp, ctx):
        heartbeat_time = datetime.fromtimestamp(timestamp / 1000, tz=timezone.utc)
        yield self.emit({**self.last_obs.value(), "event_time_utc": heartbeat_time})
        ctx.timer_service().register_event_time_timer(timestamp + HEARTBEAT_MS)


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(int(ENV.get("CHECKPOINT_INTERVAL_MS", "60000")))
    t_env = StreamTableEnvironment.create(env)
    t_env.get_config().set("table.local-time-zone", "UTC")
    t_env.get_config().set("pipeline.name", "job-b-silver-to-features")

    kafka = f"'connector' = 'kafka', 'properties.bootstrap.servers' = '{ENV['KAFKA_BOOTSTRAP']}'"
    registry = ENV["SCHEMA_REGISTRY_URL"]
    t_env.execute_sql(f"""
        CREATE TABLE silver_observations (
          system_id STRING, city_id STRING, country STRING, timezone STRING, station_id STRING, station_key STRING,
          event_time_utc TIMESTAMP(3), num_vehicles_available INT, num_docks_available INT,
          num_vehicles_disabled INT, num_docks_disabled INT, capacity INT,
          is_renting BOOLEAN, is_returning BOOLEAN, is_installed BOOLEAN,
          capacity_mismatch BOOLEAN, is_stale BOOLEAN, ingested_at TIMESTAMP(3), processed_at TIMESTAMP(3),
          schema_version STRING, pipeline_version STRING,
          WATERMARK FOR ingested_at AS ingested_at - INTERVAL '{WATERMARK_DELAY_MINUTES}' MINUTE
        ) WITH ({kafka}, 'topic' = '{ENV['TOPIC_SILVER']}',
          'properties.group.id' = 'job-b-silver-to-features', 'scan.startup.mode' = 'group-offsets',
          'properties.auto.offset.reset' = 'earliest',
          'format' = 'avro-confluent', 'avro-confluent.url' = '{registry}')""")

    schema = json.dumps(FEATURE_SCHEMA)
    columns = ", ".join(f"{n} {sql}" for n, sql, _ in FEATURE_COLUMNS)
    t_env.execute_sql(f"""
        CREATE TABLE station_features ({columns}) WITH ({kafka}, 'topic' = '{ENV['TOPIC_FEATURES']}',
          'key.format' = 'raw', 'key.fields' = 'station_key',
          'value.format' = 'avro-confluent', 'value.avro-confluent.url' = '{registry}',
          'value.avro-confluent.subject' = '{ENV['TOPIC_FEATURES']}-value',
          'value.avro-confluent.schema' = '{schema}', 'value.fields-include' = 'ALL')""")

    t_env.get_config().set("table.exec.source.idle-timeout", "2 min")
    observations = t_env.to_data_stream(t_env.from_path("silver_observations"))  # rowtime = ingested_at
    features = observations.key_by(lambda r: r.station_key, key_type=Types.STRING()) \
        .process(StationFeatures(), output_type=FEATURE_ROW_TYPE)
    t_env.create_temporary_view("features_stream", t_env.from_data_stream(features))
    casts = ", ".join(f"CAST({n} AS TIMESTAMP(3))" if sql.startswith("TIMESTAMP") else n for n, sql, _ in FEATURE_COLUMNS)
    t_env.execute_sql(f"INSERT INTO station_features SELECT {casts} FROM features_stream")


if __name__ == "__main__":
    main()
