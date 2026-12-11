"""Match a trip update to its vehicle position and correct the next-stop ETA."""

import json
import io
import logging
import math
import os
from time import monotonic
from urllib.request import urlopen

import joblib
import pandas as pd

from model_features import build_model_features

MAX_POSITION_AGE_SECONDS = 120
MISSING_START_TIME = "__MISSING_START_TIME__"
ETA_MODEL_URL = os.environ.get("ETA_MODEL_URL", "http://model-server:8080/model")
ETA_MODEL_TIMEOUT_S = float(os.environ.get("ETA_MODEL_TIMEOUT_S", "60"))
MODEL_RETRY_SECONDS = 30
MODEL_REFRESH_SECONDS = 24 * 60 * 60
_model = None
_next_download = 0.0
logger = logging.getLogger(__name__)


# just checking the values
def trip_identity(record):
    try:
        if not record.get("trip_id") or not record.get("start_date"):
            return None
        return (int(record["route_id"]), int(record["vehicle_id"]),record["trip_id"], record["start_date"],record.get("start_time"))
    except (KeyError, TypeError, ValueError, OverflowError):
        return None

def model_trip_key(record):
    return json.dumps(trip_identity(record), separators=(",", ":"))

def entity_time(record):
    try:
        timestamp = int(record["ts"])
        return timestamp if timestamp > 0 else None
    except (KeyError, TypeError, ValueError, OverflowError):
        return None

def usable_position(position):
    return ( trip_identity(position) is not None and entity_time(position) is not None)


def model_timestamp_ms(value, key, timestamp, headers):
    event_time = entity_time(value)
    return event_time * 1000 if event_time is not None else timestamp


def merge_position(trip_update, position):
    """Left join: keep the trip update even if no valid position was found."""
    speed = None
    snapshot = entity_time(trip_update)
    if position is not None and usable_position(position):
        age = snapshot - entity_time(position) if snapshot is not None else None
        if (trip_identity(trip_update) == trip_identity(position) and age is not None and 0 <= age <= MAX_POSITION_AGE_SECONDS):
            speed = int(float(position["speed_ms"]))
    return {**trip_update, "_model_velocity": speed}


def load_model(): # once a day
    global _model, _next_download
    
    if monotonic() < _next_download:
        if _model is not None:
            return _model
        raise RuntimeError("Waiting before retrying model download")

    try:
        with urlopen(ETA_MODEL_URL, timeout=ETA_MODEL_TIMEOUT_S) as response:
            model = joblib.load(io.BytesIO(response.read()))
        model.set_params(regressor__n_jobs=1)
        _model = model
        _next_download = monotonic() + MODEL_REFRESH_SECONDS
        logger.info("Model loaded successfully")

        return _model

    except Exception as exc:
        _next_download = monotonic() + MODEL_RETRY_SECONDS
        if _model is not None:
            logger.warning("Keeping previous model. There was a error: %s", exc)
            return _model
        raise


def predict_eta_error(raw_inputs):
    model = load_model()
    features = build_model_features(pd.DataFrame([raw_inputs]))
    return float(model.predict(features)[0])


def predict_next_arrival(record, predictor=predict_eta_error):
    output = {k: v for k, v in record.items() if k != "_model_velocity"}
    stops = record.get("stops") or []
    output["stops"] = stops[:1]
    velocity = record.get("_model_velocity")
    snapshot = entity_time(record)
    if not stops or velocity is None or snapshot is None or trip_identity(record) is None:
        return output

    next_stop = stops[0]
    eta = next_stop.get("arrival_time")
    if eta is None:
        return output

    try:
        features = {
            "snapshot_time_epoch": snapshot,
            "route_id": int(record["route_id"]),
            "next_stop_id": int(next_stop["stop_id"]),
            "eta": int(eta),
            "stops_left": len(stops),
            "velocity": velocity,
        }
       
        error = float(predictor(features))
        if not math.isfinite(error):
            raise ValueError("Non-finite prediction")
        corrected_eta = round(features["eta"] + error)
        scheduled = next_stop.get("scheduled_arrival")
        corrected_stop = {
            **next_stop,
            "arrival_time": corrected_eta,
            "delay": corrected_eta - scheduled if scheduled is not None else None,
        }
        logger.info("[model] bus %s stop %s: ETA correction %+.1fs", record["vehicle_id"], next_stop["stop_id"], error)
        return {**output, "stops": [corrected_stop]}
    except Exception as exc:
        logger.warning("[model] bus %s: keeping feed ETA (%s)", record.get("vehicle_id"), exc)
        return output
