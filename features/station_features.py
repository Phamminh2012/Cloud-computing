"""Station feature logic shared by the Flink feature job (online) and dataset building (offline).

One function, one source of truth: avoids training-serving skew.
Features only use observations at or before t (no leakage).

Dock counts are treated as a step function: the value at time x is the last observation at or before x.
That is correct for change-only streams (Silver drops repeated polls) and for fixed-cadence
archives (12-minute history), so one model can pretrain on history and serve on live data.
Window statistics are time-weighted for the same reason.
"""
import math
import os
from zoneinfo import ZoneInfo

FEATURE_VERSION = "station_features_v1"
WINDOW_MINUTES = int(os.environ.get("FEATURE_WINDOW_MINUTES", "60"))
LAGS_MINUTES = (15, 30)

# Model inputs, in order. Operational flags are kept for filtering, not as model inputs.
MODEL_FEATURES = [
    "num_docks_available", "num_vehicles_available", "capacity", "occupancy_ratio", "docks_ratio",
    "docks_lag_15m", "docks_lag_30m", "delta_docks_15m", "delta_docks_30m",
    "mean_docks_60m", "min_docks_60m", "max_docks_60m", "std_docks_60m",
    "local_hour", "local_day_of_week", "is_weekend", "sin_hour", "cos_hour",
]


def value_as_of(points: list, at_epoch: float):
    """Docks of the last point at or before at_epoch. points = sorted [(epoch, docks)]."""
    found = None
    for epoch, docks in points:
        if epoch > at_epoch:
            break
        found = docks
    return found


def window_stats(points: list, start: float, end: float) -> tuple:
    """Time-weighted mean/std and min/max of the step function over [start, end]. Last point is at `end`."""
    carried = value_as_of(points, start)
    segments = [] if carried is None else [(start, carried)]
    segments += [(e, d) for e, d in points if start < e <= end]
    durations = [nxt[0] - e for (e, _), nxt in zip(segments, segments[1:])]
    total = sum(durations)
    values = [d for _, d in segments]
    if total == 0:  # only the current point: no time span yet
        return float(values[-1]), values[-1], values[-1], 0.0
    mean = sum(d * w for d, w in zip(values, durations)) / total
    var = sum(w * (d - mean) ** 2 for d, w in zip(values, durations)) / total
    return mean, min(values), max(values), math.sqrt(var)


def compute_features(history: list, obs: dict, tz_name: str) -> dict:
    """history: prior [(epoch_s, docks)] for this station, sorted, all before obs time.
    obs: one silver observation (event_time_utc as aware datetime)."""
    t = obs["event_time_utc"].timestamp()
    docks = obs["num_docks_available"]
    vehicles = obs["num_vehicles_available"]
    capacity = obs.get("capacity")

    lags = {m: value_as_of(history, t - m * 60) for m in LAGS_MINUTES}
    mean, low, high, std = window_stats(history + [(t, docks)], t - WINDOW_MINUTES * 60, t)

    local = obs["event_time_utc"].astimezone(ZoneInfo(tz_name))
    hour_fraction = local.hour + local.minute / 60
    has_capacity = capacity is not None and capacity > 0

    return {
        "system_id": obs["system_id"],
        "station_id": obs["station_id"],
        "event_time_utc": obs["event_time_utc"],
        "num_docks_available": docks,
        "num_vehicles_available": vehicles,
        "capacity": capacity,
        "occupancy_ratio": vehicles / capacity if has_capacity else None,
        "docks_ratio": docks / capacity if has_capacity else None,
        "docks_lag_15m": lags[15],
        "docks_lag_30m": lags[30],
        "delta_docks_15m": None if lags[15] is None else docks - lags[15],
        "delta_docks_30m": None if lags[30] is None else docks - lags[30],
        "mean_docks_60m": mean,
        "min_docks_60m": low,
        "max_docks_60m": high,
        "std_docks_60m": std,
        "local_hour": local.hour,
        "local_day_of_week": local.weekday(),
        "is_weekend": local.weekday() >= 5,
        "sin_hour": math.sin(2 * math.pi * hour_fraction / 24),
        "cos_hour": math.cos(2 * math.pi * hour_fraction / 24),
        "is_installed": obs.get("is_installed"),
        "is_renting": obs.get("is_renting"),
        "is_returning": obs.get("is_returning"),
        "feature_version": FEATURE_VERSION,
    }


def prune(points: list, keep_after: float) -> list:
    """Keep points after keep_after plus the last one at/before it (it still defines the value at keep_after)."""
    older = [p for p in points if p[0] <= keep_after]
    return older[-1:] + [p for p in points if p[0] > keep_after]


def update(history: list, obs: dict, tz_name: str):
    """Streaming step for one station. Returns (new_history, features); features=None for out-of-order events."""
    t = obs["event_time_utc"].timestamp()
    if history and t <= history[-1][0]:
        return history, None  # late/out-of-order: state only moves forward in event time
    features = compute_features(history, obs, tz_name)
    horizon = max(WINDOW_MINUTES, *LAGS_MINUTES) * 60
    return prune(history + [(t, obs["num_docks_available"])], t - horizon), features
