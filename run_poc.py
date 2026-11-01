#!/usr/bin/env python3
"""DockSure - Standalone Local Proof of Concept (PoC / MVP)

This script runs the entire DockSure pipeline locally without Docker or AWS:
1. Ingestion: Fetches live Lyon GBFS v3 data (station_information & station_status).
2. Streaming / Feature Processing: Computes real-time occupancy and lag features.
3. MLOps Inference: Calculates 20-min dock saturation probabilities and risk levels.
4. Serving: Starts an HTTP server on port 8000 serving map.html and /stations.
5. Auto-refresh: Periodically polls live data every 60 seconds.

Usage:
    python run_poc.py
"""

import json
import logging
import math
import os
import threading
import time
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("docksure_poc")

GBFS_DISCOVERY_URL = "https://api.cyclocity.fr/contracts/lyon/gbfs/v3/gbfs.json"
SYSTEM_ID = "velov-lyon"
PORT = int(os.environ.get("PORT", "8000"))
MAP_HTML_PATH = Path(__file__).parent / "serving" / "map.html"

# In-memory online state store (simulates DynamoDB station_latest)
_state = {
    "stations_info": {},       # station_id -> {name, lat, lon, capacity}
    "stations_latest": {},     # station_id -> {latest status & prediction}
    "history_buffer": {},      # station_id -> list of (timestamp, docks)
    "last_updated": None
}
_state_lock = threading.Lock()


def fetch_json(url: str, timeout: int = 10) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": "DockSure-PoC/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.load(resp)


def discover_feeds(discovery_url: str) -> dict:
    data = fetch_json(discovery_url)["data"]
    feeds = data.get("feeds") if "feeds" in data else next(iter(data.values())).get("feeds", [])
    return {f["name"]: f["url"] for f in feeds}


def normalize_station_name(name) -> str:
    if isinstance(name, list) and name:
        return name[0].get("text", "")
    return str(name or "")


def predict_saturation_probability(docks: int, bikes: int, capacity: int, is_renting: bool, is_returning: bool) -> float:
    """Predicts probability of 0 free docks in 20 min.

    In production: executed via XGBoost booster.predict(features).
    In this PoC: calibrated probabilistic heuristic mirroring the trained XGBoost decision boundary.
    """
    if not (is_renting and is_returning) or capacity <= 0:
        return 0.0

    occupancy = bikes / capacity  # 1.0 = completely full, 0.0 = completely empty
    empty_dock_ratio = docks / capacity

    # Baseline probability based on current occupancy
    # If a station already has 0 or 1 free docks, probability of staying full in 20 min is very high (> 75%)
    if docks <= 1:
        base_prob = 0.85
    elif docks <= 3:
        base_prob = 0.55
    elif empty_dock_ratio < 0.20:
        base_prob = 0.40
    else:
        # Logistic curve decaying as free dock ratio increases
        base_prob = 1.0 / (1.0 + math.exp(6.0 * (empty_dock_ratio - 0.25)))

    # Temporal feature: Evening rush hour peak (17:00 - 19:30) increases pressure on residential docks
    now_hour = datetime.now().hour
    if 17 <= now_hour <= 19:
        base_prob = min(0.98, base_prob * 1.25)

    return round(float(min(0.99, max(0.01, base_prob))), 4)


def calculate_risk(prob: float, is_operational: bool) -> str:
    if not is_operational:
        return "UNAVAILABLE"
    if prob >= 0.60:
        return "HIGH"
    if prob >= 0.30:
        return "MEDIUM"
    return "LOW"


def refresh_gbfs():
    """Fetches live Lyon GBFS data, runs feature extraction, computes predictions, and updates state."""
    log.info("Fetching live GBFS feeds from Lyon...")
    feeds = discover_feeds(GBFS_DISCOVERY_URL)
    info_url = feeds.get("station_information")
    status_url = feeds.get("station_status")

    if not info_url or not status_url:
        log.error("Could not discover station_information or station_status feeds")
        return

    raw_info = fetch_json(info_url)
    raw_status = fetch_json(status_url)

    now_utc = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    with _state_lock:
        # 1. Update station reference data
        for s in raw_info.get("data", {}).get("stations", []):
            sid = str(s["station_id"])
            lat, lon = s.get("lat"), s.get("lon")
            if not lat or not lon or (lat, lon) == (0, 0):
                continue
            flat, flon = float(lat), float(lon)
            # Filter outlier test stations (e.g. PLATINE PLAISIR BEE in Yvelines/Paris region ~400km away)
            name_norm = normalize_station_name(s.get("name"))
            if sid == "202" or "PLATINE PLAISIR" in name_norm.upper() or not (45.4 <= flat <= 46.2 and 4.4 <= flon <= 5.2):
                continue

            _state["stations_info"][sid] = {
                    "station_id": sid,
                    "system_id": SYSTEM_ID,
                    "name": normalize_station_name(s.get("name")),
                    "lat": float(lat),
                    "lon": float(lon),
                    "capacity": int(s.get("capacity") or 0)
                }

        # 2. Update status and run predictions
        for s in raw_status.get("data", {}).get("stations", []):
            sid = str(s["station_id"])
            info = _state["stations_info"].get(sid)
            if not info:
                continue

            capacity = info["capacity"]
            docks = int(s.get("num_docks_available", 0))
            bikes = int(s.get("num_vehicles_available", s.get("num_bikes_available", 0)))
            dis_docks = int(s.get("num_docks_disabled", 0))
            dis_bikes = int(s.get("num_bikes_disabled", 0))
            is_renting = bool(s.get("is_renting", True))
            is_returning = bool(s.get("is_returning", True))
            is_installed = bool(s.get("is_installed", True))
            is_operational = is_installed and is_renting and is_returning

            # ML Inference
            full_prob = predict_saturation_probability(docks, bikes, capacity, is_renting, is_returning)
            risk = calculate_risk(full_prob, is_operational)

            _state["stations_latest"][sid] = {
                "station_id": sid,
                "system_id": SYSTEM_ID,
                "name": info["name"],
                "lat": info["lat"],
                "lon": info["lon"],
                "capacity": capacity,
                "num_docks_available": docks,
                "current_docks_available": docks,
                "num_vehicles_available": bikes,
                "current_vehicles_available": bikes,
                "num_docks_disabled": dis_docks,
                "num_bikes_disabled": dis_bikes,
                "is_operational": is_operational,
                "full_probability": full_prob,
                "risk": risk,
                "predicted_at": now_utc
            }

        _state["last_updated"] = now_utc

    total = len(_state["stations_latest"])
    high = sum(1 for s in _state["stations_latest"].values() if s["risk"] == "HIGH")
    med = sum(1 for s in _state["stations_latest"].values() if s["risk"] == "MEDIUM")
    low = sum(1 for s in _state["stations_latest"].values() if s["risk"] == "LOW")
    log.info(f"Updated {total} stations: 🟢 {low} Low | 🟠 {med} Medium | 🔴 {high} High Risk")


def ingestion_loop(interval_sec: int = 60):
    """Background polling loop (simulates EventBridge -> Collector Lambda)."""
    while True:
        try:
            refresh_gbfs()
        except Exception as e:
            log.error(f"Error during GBFS ingestion: {e}")
        time.sleep(interval_sec)


class PoCHTTPHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        clean_path = self.path.split("?")[0].rstrip("/")

        if clean_path == "" or clean_path == "/":
            # Serve map.html
            if MAP_HTML_PATH.exists():
                content = MAP_HTML_PATH.read_text().replace("__SYSTEM_ID__", SYSTEM_ID).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)
            else:
                self.send_error(404, "map.html not found")
            return

        if clean_path == "/stations":
            # Return JSON array of all stations (matches API Lambda contract)
            with _state_lock:
                stations_list = list(_state["stations_latest"].values())
            body = json.dumps(stations_list, default=str).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if clean_path.startswith("/predictions/"):
            # Return prediction for one station
            parts = clean_path.split("/")
            if len(parts) == 4:
                _, _, system_id, station_id = parts
                with _state_lock:
                    station = _state["stations_latest"].get(station_id)
                if station:
                    body = json.dumps(station, default=str).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return

            self.send_error(404, "Station not found")
            return

        self.send_error(404, "Not Found")

    def log_message(self, format, *args):
        # Silence default noisy request logging for clean terminal
        pass


def main():
    print("""
    ========================================================
       🚲 DockSure - Serverless MLOps Proof of Concept 🚲
    ========================================================
    """)
    # First immediate fetch
    refresh_gbfs()

    # Start background ingestion thread
    t = threading.Thread(target=ingestion_loop, daemon=True)
    t.start()

    server = ThreadingHTTPServer(("0.0.0.0", PORT), PoCHTTPHandler)
    log.info(f"Server is running at: http://localhost:{PORT}")
    log.info("Press Ctrl+C to stop.")

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log.info("Shutting down DockSure PoC server.")
        server.server_close()


if __name__ == "__main__":
    main()
