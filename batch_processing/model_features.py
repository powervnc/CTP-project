"""Build the production feature set selected by the version 3 notebook."""

import numpy as np
import pandas as pd
from pandas import DataFrame


LOCAL_TIMEZONE = "Europe/Bucharest"
MODEL_INPUT_COLUMNS = (
    "snapshot_time_epoch",
    "route_id",
    "next_stop_id",
    "eta",
    "stops_left",
    "velocity",
)
NUMERIC_FEATURE_COLUMNS = (
    "seconds_to_eta",
    "velocity",
    "stops_left",
    "low_speed",
    "zero_speed",
    "eta_speed",
    "seconds_per_stop",
    "period_night",
    "period_morning",
    "period_afternoon",
    "period_evening",
    "hour_sin",
    "hour_cos",
    "weekday_sin",
    "weekday_cos",
)
CATEGORICAL_FEATURE_COLUMNS = ("route_id", "next_stop_id")
MODEL_FEATURE_COLUMNS = (*NUMERIC_FEATURE_COLUMNS, *CATEGORICAL_FEATURE_COLUMNS)


def build_model_features(rows: DataFrame) -> DataFrame:
    """Create the same operational, calendar, route, and stop features as v3."""
    missing_columns = sorted(set(MODEL_INPUT_COLUMNS) - set(rows.columns))
    if missing_columns:
        raise ValueError(f"Model input is missing required columns: {missing_columns}")

    snapshot_time = pd.to_numeric(rows["snapshot_time_epoch"], errors="raise")
    eta = pd.to_numeric(rows["eta"], errors="raise")
    velocity = pd.to_numeric(rows["velocity"], errors="raise")
    stops_left = pd.to_numeric(rows["stops_left"], errors="raise")
    numeric_inputs = (snapshot_time, eta, velocity, stops_left)
    if any(values.isna().any() for values in numeric_inputs):
        raise ValueError("Model input contains missing numeric values")
    if any(
        not np.isfinite(values.to_numpy(dtype=float)).all()
        for values in numeric_inputs
    ):
        raise ValueError("Model input contains non-finite numeric values")

    if rows["route_id"].isna().any() or rows["next_stop_id"].isna().any():
        raise ValueError("Model input contains a missing route or next-stop ID")

    local_time = pd.to_datetime(snapshot_time, unit="s", utc=True).dt.tz_convert(
        LOCAL_TIMEZONE
    )
    hour = (
        local_time.dt.hour
        + local_time.dt.minute / 60
        + local_time.dt.second / 3600
    )
    weekday = local_time.dt.day_of_week
    seconds_to_eta = eta - snapshot_time

    features = pd.DataFrame(index=rows.index)
    features["seconds_to_eta"] = seconds_to_eta
    features["velocity"] = velocity
    features["stops_left"] = stops_left
    features["low_speed"] = velocity.le(3).astype(int)
    features["zero_speed"] = velocity.eq(0).astype(int)
    features["eta_speed"] = seconds_to_eta * velocity
    features["seconds_per_stop"] = seconds_to_eta / stops_left.clip(lower=1)
    features["period_night"] = ((hour >= 0) & (hour < 6)).astype(int)
    features["period_morning"] = ((hour >= 6) & (hour < 12)).astype(int)
    features["period_afternoon"] = ((hour >= 12) & (hour < 18)).astype(int)
    features["period_evening"] = ((hour >= 18) & (hour < 24)).astype(int)
    features["hour_sin"] = np.sin(2 * np.pi * hour / 24)
    features["hour_cos"] = np.cos(2 * np.pi * hour / 24)
    features["weekday_sin"] = np.sin(2 * np.pi * weekday / 7)
    features["weekday_cos"] = np.cos(2 * np.pi * weekday / 7)
    features["route_id"] = rows["route_id"].astype("string")
    features["next_stop_id"] = rows["next_stop_id"].astype("string")
    return features.loc[:, list(MODEL_FEATURE_COLUMNS)]
