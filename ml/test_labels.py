"""Run: python -m ml.test_labels"""
import pandas as pd

from ml.labels import add_labels, feature_window_covered

T0 = pd.Timestamp("2026-10-09 06:00", tz="UTC")


def frame(rows):
    return pd.DataFrame([{"system_id": "s", "station_key": f"s:{k}", "event_time_utc": T0 + pd.Timedelta(minutes=m),
                          "num_docks_available": d, "is_installed": True, "is_renting": True, "is_returning": r}
                         for k, m, d, r in rows])


def label_at(out, key, minute):
    row = out[(out.station_key == f"s:{key}") & (out.event_time_utc == T0 + pd.Timedelta(minutes=minute))].iloc[0]
    return row.label_valid, row.label_full


def test_label_uses_value_as_of_t_plus_horizon():
    out = add_labels(frame([(1, 0, 5, True), (1, 12, 3, True), (1, 24, 0, True), (1, 36, 2, True)]), 20)
    assert label_at(out, 1, 0) == (True, False)   # value at 20 = obs at 12 (3 docks)
    assert label_at(out, 1, 12) == (True, True)   # value at 32 = obs at 24 (0 docks)


def test_quiet_station_label_carried_when_system_observed():
    rows = [(1, 0, 0, True)] + [(2, m, 5, True) for m in range(0, 41, 10)]  # station 1 never changes, full
    assert label_at(add_labels(frame(rows), 20), 1, 0) == (True, True)


def test_no_label_without_evidence_near_target():
    out = add_labels(frame([(1, 0, 5, True), (1, 120, 0, True)]), 20)  # collection gap
    assert label_at(out, 1, 0) == (False, False)


def test_returns_disabled_is_not_full():
    out = add_labels(frame([(1, 0, 5, True), (1, 10, 0, False), (1, 30, 0, False)]), 20)
    assert label_at(out, 1, 0) == (False, False)  # target state is an outage, not demand
    assert label_at(out, 1, 10) == (False, False)  # current state is an outage too


def test_feature_window_coverage_flags_gaps():
    df = frame([(1, m, 5, True) for m in (0, 15, 30, 45, 60, 180)])
    covered = dict(zip(df.event_time_utc, feature_window_covered(df, 60)))
    assert covered[T0 + pd.Timedelta(minutes=60)]       # observed every 15 min before
    assert not covered[T0 + pd.Timedelta(minutes=180)]  # 2-hour gap before it


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
    print("ok")
