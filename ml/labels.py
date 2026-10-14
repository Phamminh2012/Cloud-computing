"""Offline label generation: label at t = (num_docks_available at t + horizon) == 0.

Dock counts are a step function (value at x = last observation at or before x), matching the
feature logic. A label is only trusted when there is evidence the source was being observed near
t + horizon (some observation of the same system within tolerance) - otherwise a collection gap
could silently carry a stale value forward. Operational outages never become "full" labels.
"""
import os

import pandas as pd

LABEL_EVIDENCE_TOLERANCE_MINUTES = int(os.environ.get("LABEL_EVIDENCE_TOLERANCE_MINUTES", "15"))


def is_operational(df: pd.DataFrame) -> pd.Series:
    stale = df["is_stale"] if "is_stale" in df else False
    return (df["is_installed"].fillna(True).astype(bool) & df["is_renting"].astype(bool)
            & df["is_returning"].astype(bool) & ~pd.Series(stale, index=df.index).astype(bool))


def system_observed_near(df: pd.DataFrame, times: pd.Series) -> pd.Series:
    """True where the same system has any observation within tolerance of `times` (the collector was running)."""
    evidence = df[["system_id", "event_time_utc"]].drop_duplicates().rename(columns={"event_time_utc": "evidence_time"})
    probe = pd.DataFrame({"system_id": df["system_id"], "probe_time": times, "row": df.index})
    found = pd.merge_asof(probe.sort_values("probe_time"), evidence.sort_values("evidence_time"),
                          left_on="probe_time", right_on="evidence_time", by="system_id", direction="nearest",
                          tolerance=pd.Timedelta(minutes=LABEL_EVIDENCE_TOLERANCE_MINUTES))
    return found.set_index("row")["evidence_time"].notna().reindex(df.index)


def feature_window_covered(df: pd.DataFrame, window_minutes: int) -> pd.Series:
    """Rows whose look-back window had no collection gap (lags/rolling stats are not hours stale)."""
    covered = pd.Series(True, index=df.index)
    for minutes in range(15, window_minutes + 1, 15):
        covered &= system_observed_near(df, df["event_time_utc"] - pd.Timedelta(minutes=minutes))
    return covered


def add_labels(obs: pd.DataFrame, horizon_minutes: int) -> pd.DataFrame:
    """obs: one row per observation with station_key, system_id, event_time_utc (UTC), num_docks_available,
    is_installed, is_renting, is_returning[, is_stale]. Returns obs + target_time, label_full, label_valid."""
    df = obs.copy()
    df["operational"] = is_operational(df)
    df["target_time"] = df["event_time_utc"] + pd.Timedelta(minutes=horizon_minutes)

    future = df[["station_key", "event_time_utc", "num_docks_available", "operational"]].rename(columns={
        "event_time_utc": "target_obs_time", "num_docks_available": "target_docks", "operational": "target_operational"})
    labeled = pd.merge_asof(
        df.sort_values("target_time"), future.sort_values("target_obs_time"),
        left_on="target_time", right_on="target_obs_time", by="station_key", direction="backward")

    labeled = labeled.reset_index(drop=True)
    labeled["label_valid"] = (labeled["target_obs_time"].notna() & system_observed_near(labeled, labeled["target_time"])
                              & labeled["operational"] & labeled["target_operational"].fillna(False).astype(bool))
    labeled["label_full"] = labeled["target_docks"].eq(0) & labeled["label_valid"]
    return labeled.drop(columns=["target_obs_time"]).sort_values(["station_key", "event_time_utc"])
