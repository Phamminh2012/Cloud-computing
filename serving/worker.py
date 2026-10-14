"""Prediction worker: feature events -> approved model -> prediction events (Kafka) + latest state (DynamoDB).

Run: python -m serving.worker
"""
import json
import logging
import math
import os
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from collector.collector import BRONZE_BUCKET, s3_client
from features.station_features import FEATURE_VERSION, MODEL_FEATURES

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092")
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8085")
TOPIC_FEATURES = os.environ.get("TOPIC_FEATURES", "station.features.gold")
TOPIC_PREDICTIONS = os.environ.get("TOPIC_PREDICTIONS", "station.predictions")
FORECAST_HORIZON_MINUTES = int(os.environ.get("FORECAST_HORIZON_MINUTES", "20"))
MODEL_BUCKET = os.environ.get("MODEL_BUCKET", BRONZE_BUCKET)
MODEL_POINTER_KEY = os.environ.get("MODEL_POINTER_KEY", "models/production.json")
ONLINE_TABLE = os.environ.get("ONLINE_TABLE", "station_latest")
DYNAMODB_ENDPOINT_URL = os.environ.get("DYNAMODB_ENDPOINT_URL") or None
# Replayed (old) predictions go to Kafka/Gold only; the online store holds what is current.
ONLINE_MAX_AGE_MINUTES = int(os.environ.get("ONLINE_MAX_AGE_MINUTES", "30"))
ONLINE_MIN_PROBABILITY_CHANGE = float(os.environ.get("ONLINE_MIN_PROBABILITY_CHANGE", "0.02"))
SCHEMA_PATH = os.environ.get("PREDICTION_SCHEMA_PATH", "schemas/prediction_v1.avsc")

log = logging.getLogger("worker")


def log_event(message: str, **fields) -> None:
    log.info(json.dumps({"component": "prediction_worker", "message": message, **fields}, default=str))


def feature_vector(features: dict) -> list:
    return [math.nan if features[n] is None else float(features[n]) for n in MODEL_FEATURES]


def is_operational(features: dict) -> bool:
    """A full-probability is only meaningful for a station that is open for normal use."""
    return (features["is_installed"] is not False and features["is_renting"] and features["is_returning"]
            and not features["is_stale"])


def to_prediction(features: dict, probability: float, model_version: str) -> dict:
    t = features["event_time_utc"]
    return {
        "system_id": features["system_id"],
        "station_id": features["station_id"],
        "station_key": features["station_key"],
        "prediction_time": t,
        "forecast_time": t + timedelta(minutes=FORECAST_HORIZON_MINUTES),
        "forecast_horizon_minutes": FORECAST_HORIZON_MINUTES,
        "current_docks_available": features["num_docks_available"],
        "capacity": features["capacity"],
        "full_probability": probability,
        "is_operational": is_operational(features),
        "model_version": model_version,
        "feature_version": features["feature_version"],
        "predicted_at": datetime.now(timezone.utc),
    }


class OnlineStore:
    """Latest state per station in DynamoDB; writes only when something a rider would see changed."""

    def __init__(self, table):
        self.table = table
        self.last_written = {}

    def should_write(self, p: dict, now: datetime) -> bool:
        if now - p["prediction_time"] > timedelta(minutes=ONLINE_MAX_AGE_MINUTES):
            return False
        last = self.last_written.get(p["station_key"])
        return (last is None or last["current_docks_available"] != p["current_docks_available"]
                or abs(last["full_probability"] - p["full_probability"]) >= ONLINE_MIN_PROBABILITY_CHANGE
                or last["is_operational"] != p["is_operational"])

    def write(self, predictions: list) -> int:
        now = datetime.now(timezone.utc)
        changed = [p for p in predictions if self.should_write(p, now)]
        with self.table.batch_writer(overwrite_by_pkeys=["station_key"]) as batch:
            for p in changed:
                batch.put_item(Item={
                    k: (v.isoformat().replace("+00:00", "Z") if isinstance(v, datetime)
                        else Decimal(str(round(v, 4))) if isinstance(v, float) else v)
                    for k, v in p.items() if v is not None})
                self.last_written[p["station_key"]] = p
        return len(changed)


def load_model(s3):
    import xgboost as xgb

    pointer = json.loads(s3.get_object(Bucket=MODEL_BUCKET, Key=MODEL_POINTER_KEY)["Body"].read())
    if pointer["feature_version"] != FEATURE_VERSION or pointer["forecast_horizon_minutes"] != FORECAST_HORIZON_MINUTES:
        raise RuntimeError(f"model {pointer['model_version']} does not match feature/horizon config")
    booster = xgb.Booster()
    booster.load_model(bytearray(s3.get_object(Bucket=MODEL_BUCKET, Key=pointer["model_key"])["Body"].read()))
    return booster, pointer["model_version"]


def wait_for_model(s3):
    while True:
        try:
            return load_model(s3)
        except s3.exceptions.NoSuchKey:
            log_event("no production model yet; train one with ml/train.py", pointer=MODEL_POINTER_KEY)
            time.sleep(30)


def main() -> None:
    import boto3
    import numpy as np
    import xgboost as xgb
    from confluent_kafka import Consumer, SerializingProducer
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
    from confluent_kafka.serialization import MessageField, SerializationContext, StringSerializer

    s3 = s3_client()
    booster, model_version = wait_for_model(s3)
    log_event("model loaded", model_version=model_version)

    registry = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    consumer = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP, "group.id": "prediction-worker",
                         "auto.offset.reset": "earliest"})
    decode = AvroDeserializer(registry)  # batch consume() needs a plain Consumer, so decode explicitly
    context = SerializationContext(TOPIC_FEATURES, MessageField.VALUE)
    producer = SerializingProducer({
        "bootstrap.servers": KAFKA_BOOTSTRAP, "linger.ms": 50,
        "key.serializer": StringSerializer(),
        "value.serializer": AvroSerializer(registry, open(SCHEMA_PATH).read())})
    consumer.subscribe([TOPIC_FEATURES])
    store = OnlineStore(boto3.resource("dynamodb", endpoint_url=DYNAMODB_ENDPOINT_URL).Table(ONLINE_TABLE))

    while True:
        messages = [m for m in consumer.consume(num_messages=1000, timeout=1.0) if m.error() is None]
        if not messages:
            continue
        rows = []
        for m in messages:
            features = decode(m.value(), context)
            features["event_time_utc"] = features["event_time_utc"].astimezone(timezone.utc)
            rows.append(features)
        probabilities = booster.predict(xgb.DMatrix(np.array([feature_vector(f) for f in rows]),
                                                    feature_names=MODEL_FEATURES))
        predictions = [to_prediction(f, float(p), model_version) for f, p in zip(rows, probabilities)]
        for p in predictions:
            producer.produce(TOPIC_PREDICTIONS, key=p["station_key"], value=p)
        producer.flush()
        written = store.write(predictions)
        log_event("batch scored", predictions=len(predictions), online_writes=written,
                  latest_prediction_time=predictions[-1]["prediction_time"])


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    main()
