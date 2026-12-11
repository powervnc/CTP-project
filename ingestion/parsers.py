"""Parsing: GTFS-Realtime protobuf entity -> plain, JSON-serializable record.

Records hold ids only (no names) and times as epoch seconds.
"""
from typing import Any, Callable

from google.transit import gtfs_realtime_pb2

STATUS = gtfs_realtime_pb2.VehiclePosition.VehicleStopStatus.Name
ALERT_CAUSE = gtfs_realtime_pb2.Alert.Cause.Name
ALERT_EFFECT = gtfs_realtime_pb2.Alert.Effect.Name

Record = dict[str, Any]


def parse_vehicle_position(e: gtfs_realtime_pb2.FeedEntity, feed_ts: int) -> Record:
    v = e.vehicle
    return {
        "vehicle_id": v.vehicle.id,
        "route_id": v.trip.route_id,
        "trip_id": v.trip.trip_id,
        "start_date": v.trip.start_date,
        "start_time": v.trip.start_time,
        "stop_id": v.stop_id,
        "stop_sequence": v.current_stop_sequence,
        "status": STATUS(v.current_status),
        "lat": v.position.latitude,
        "lon": v.position.longitude,
        "bearing": v.position.bearing,
        "speed_ms": v.position.speed,
        "ts": v.timestamp,
        "feed_ts": feed_ts,
    }


def parse_trip_update(e: gtfs_realtime_pb2.FeedEntity, feed_ts: int) -> Record:
    t = e.trip_update
    return {
        "vehicle_id": t.vehicle.id,
        "route_id": t.trip.route_id,
        "trip_id": t.trip.trip_id,
        "start_date": t.trip.start_date,
        "start_time": t.trip.start_time,
        "stops": [
            {
                "stop_id": s.stop_id,
                "stop_sequence": s.stop_sequence,
                "arrival_time": s.arrival.time or None,
                "departure_time": s.departure.time or None,
                "delay": s.arrival.delay if s.arrival.HasField("delay") else None,
            }
            for s in t.stop_time_update
        ],
        "ts": t.timestamp,
        "feed_ts": feed_ts,
    }


def parse_service_alert(e: gtfs_realtime_pb2.FeedEntity, feed_ts: int) -> Record:
    a = e.alert

    def text(translated: gtfs_realtime_pb2.TranslatedString) -> str | None:
        return translated.translation[0].text if translated.translation else None

    return {
        "alert_id": e.id,
        "header": text(a.header_text),
        "description": text(a.description_text),
        "cause": ALERT_CAUSE(a.cause),
        "effect": ALERT_EFFECT(a.effect),
        "route_ids": [i.route_id for i in a.informed_entity if i.route_id],
        "stop_ids": [i.stop_id for i in a.informed_entity if i.stop_id],
        "feed_ts": feed_ts,
    }


PARSERS: dict[str, Callable[[gtfs_realtime_pb2.FeedEntity, int], Record]] = {
    "vehiclePositions": parse_vehicle_position,
    "tripUpdates": parse_trip_update,
    "serviceAlerts": parse_service_alert,
}
