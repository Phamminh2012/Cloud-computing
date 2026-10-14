"""Run: python -m features.test_station_features"""
from datetime import datetime, timedelta, timezone

from features.station_features import MODEL_FEATURES, update

T0 = datetime(2026, 10, 9, 6, 0, tzinfo=timezone.utc)  # 08:00 Paris (CEST), Friday


def obs(minutes, docks, capacity=20):
    return {"system_id": "velov-lyon", "station_id": "1024", "event_time_utc": T0 + timedelta(minutes=minutes),
            "num_docks_available": docks, "num_vehicles_available": capacity - docks, "capacity": capacity}


def run(points):
    history, out = [], []
    for minutes, docks in points:
        history, f = update(history, obs(minutes, docks), "Europe/Paris")
        out.append(f)
    return history, out


def test_lags_from_one_minute_data():
    _, out = run([(m, 30 - m) for m in range(31)])  # docks drop by 1 each minute
    last = out[-1]
    assert last["num_docks_available"] == 0
    assert last["docks_lag_15m"] == 15 and last["docks_lag_30m"] == 30
    assert last["delta_docks_15m"] == -15 and last["min_docks_60m"] == 0 and last["max_docks_60m"] == 30


def test_lags_from_twelve_minute_data_are_as_of():
    _, out = run([(0, 10), (12, 8), (24, 6), (36, 4)])
    last = out[-1]  # t=36: value at 21 is the 12-min point, value at 6 is the 0-min point
    assert last["docks_lag_15m"] == 8 and last["docks_lag_30m"] == 10


def test_sparse_change_only_stream_carries_value_forward():
    _, out = run([(0, 10), (50, 2)])  # station quiet for 50 minutes, then 8 bikes returned
    last = out[-1]
    assert last["docks_lag_15m"] == 10 and last["delta_docks_15m"] == -8
    # time-weighted over [t-60, t]: no data before minute 0, so 50 min at 10 then the current point
    assert last["mean_docks_60m"] == 10 and last["min_docks_60m"] == 2


def test_time_weighted_mean():
    _, out = run([(0, 10), (60, 0), (90, 0)])  # at t=90 window [30, 90]: 30 min at 10, 30 min at 0
    assert out[-1]["mean_docks_60m"] == 5 and out[-1]["std_docks_60m"] == 5


def test_no_lag_before_any_history():
    _, out = run([(0, 10)])
    assert out[0]["docks_lag_15m"] is None and out[0]["delta_docks_15m"] is None


def test_no_future_leakage_and_out_of_order_dropped():
    history, out = run([(0, 10), (10, 9), (5, 1)])
    assert out[2] is None                       # late event ignored
    assert [d for _, d in history] == [10, 9]   # state unchanged
    assert out[0]["max_docks_60m"] == 10        # first feature only saw itself


def test_local_time_and_capacity_edge_cases():
    _, out = run([(0, 5)])
    f = out[0]
    assert f["local_hour"] == 8 and f["local_day_of_week"] == 4 and f["is_weekend"] is False
    assert set(MODEL_FEATURES) <= set(f)
    zero = update([], {**obs(0, 0, capacity=0)}, "Europe/Paris")[1]
    assert zero["occupancy_ratio"] is None and zero["docks_ratio"] is None


def test_history_is_pruned():
    history, _ = run([(m, 5) for m in range(0, 200, 10)])
    assert history[0][0] == history[-1][0] - 60 * 60  # last point at/before the window start is kept


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
    print("ok")
