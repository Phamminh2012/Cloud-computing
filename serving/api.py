"""Prediction API + map page. One Lambda behind a Function URL on AWS; `python -m serving.api` locally.

GET /                                       map page
GET /stations                               all stations with latest state + prediction + risk label
GET /predictions/{system_id}/{station_id}   latest prediction for one station
"""
import json
import os
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from bridge.bridge import feed_prefix, list_keys, normalize_information, read_envelope
from collector.collector import SYSTEM_ID, s3_client

ONLINE_TABLE = os.environ.get("ONLINE_TABLE", "station_latest")
DYNAMODB_ENDPOINT_URL = os.environ.get("DYNAMODB_ENDPOINT_URL") or None
# Risk labels are a business rule on top of the model output, not part of the model.
RISK_MEDIUM = float(os.environ.get("RISK_MEDIUM_THRESHOLD", "0.3"))
RISK_HIGH = float(os.environ.get("RISK_HIGH_THRESHOLD", "0.6"))
STATION_INFO_CACHE_SECONDS = 3600
MAP_HTML = (Path(__file__).parent / "map.html").read_text()

_cache = {"stations": None, "loaded_at": 0.0}


def risk_label(probability, operational) -> str:
    if probability is None:
        return "UNKNOWN"
    if not operational:
        return "UNAVAILABLE"
    return "HIGH" if probability >= RISK_HIGH else "MEDIUM" if probability >= RISK_MEDIUM else "LOW"


def plain(item: dict) -> dict:
    return {k: (float(v) if isinstance(v, Decimal) and v % 1 else int(v) if isinstance(v, Decimal) else v)
            for k, v in item.items()}


def station_information() -> list:
    """Latest station_information snapshot from Bronze (reference data for the map), cached per container."""
    if _cache["stations"] is None or time.time() - _cache["loaded_at"] > STATION_INFO_CACHE_SECONDS:
        s3 = s3_client()
        since = datetime.now(timezone.utc) - timedelta(days=2)
        keys = list_keys(s3, "station_information", f"{feed_prefix('station_information')}dt={since:%Y-%m-%d}")
        _cache["stations"] = normalize_information(read_envelope(s3, keys[-1])) if keys else []
        _cache["loaded_at"] = time.time()
    return _cache["stations"]


def online_table():
    import boto3
    return boto3.resource("dynamodb", endpoint_url=DYNAMODB_ENDPOINT_URL).Table(ONLINE_TABLE)


def with_risk(item: dict) -> dict:
    item = plain(item)
    item["risk"] = risk_label(item.get("full_probability"), item.get("is_operational", True))
    return item


def usable_location(info: dict) -> bool:
    """The feed has placeholder stations at lat/lon 0,0 (no name): they cannot be drawn and break the map bounds."""
    lat, lon = info.get("lat"), info.get("lon")
    return lat is not None and lon is not None and (lat, lon) != (0, 0)


def list_stations() -> list:
    table, latest, kw = online_table(), {}, {}
    while True:  # small table (one item per station): a scan is fine
        page = table.scan(**kw)
        latest.update({i["station_key"]: i for i in page["Items"]})
        if "LastEvaluatedKey" not in page:
            break
        kw["ExclusiveStartKey"] = page["LastEvaluatedKey"]
    stations = []
    for info in station_information():
        if not usable_location(info):
            continue
        state = latest.get(f"{info['system_id']}:{info['station_id']}", {})
        stations.append(with_risk({**info, **state}))
    return stations


def get_prediction(system_id: str, station_id: str):
    item = online_table().get_item(Key={"station_key": f"{system_id}:{station_id}"}).get("Item")
    return None if item is None else with_risk(item)


def route(method: str, path: str):
    """Returns (status, content_type, body)."""
    if method != "GET":
        return 405, "application/json", {"error": "method not allowed"}
    parts = [p for p in path.split("/") if p]
    if not parts:
        return 200, "text/html; charset=utf-8", MAP_HTML.replace("__SYSTEM_ID__", SYSTEM_ID)
    if parts == ["stations"]:
        return 200, "application/json", list_stations()
    if len(parts) == 3 and parts[0] == "predictions":
        prediction = get_prediction(parts[1], parts[2])
        return (200, "application/json", prediction) if prediction else (404, "application/json", {"error": "not found"})
    return 404, "application/json", {"error": "not found"}


def handler(event, context):
    """AWS Lambda Function URL entry point."""
    status, content_type, body = route(event["requestContext"]["http"]["method"], event.get("rawPath", "/"))
    return {"statusCode": status, "headers": {"Content-Type": content_type},
            "body": body if isinstance(body, str) else json.dumps(body, default=str)}


class LocalHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        status, content_type, body = route("GET", self.path.split("?")[0])
        payload = (body if isinstance(body, str) else json.dumps(body, default=str)).encode()
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


if __name__ == "__main__":
    port = int(os.environ.get("API_PORT", "8000"))
    print(json.dumps({"component": "api", "message": "listening", "port": port}))
    ThreadingHTTPServer(("0.0.0.0", port), LocalHandler).serve_forever()
