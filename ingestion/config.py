"""Settings for the ingestion service."""

STATIC_URL = "https://external.gtfs.ro/cluj/CLUJ.zip"
BASE = "https://cluj-rt-feed.gtfs.ro/"
INTERVAL = 10  # seconds between polls

# feed endpoint -> topic name
FEEDS: dict[str, str] = {
    "vehiclePositions": "vehicle_positions",
    "tripUpdates": "trip_updates",
    "serviceAlerts": "service_alerts",
}

# topic -> record field used as the message key (keeps one vehicle's updates ordered)
KEY_FIELD: dict[str, str] = {
    "vehicle_positions": "vehicle_id",
    "trip_updates": "vehicle_id",
    "service_alerts": "alert_id",
}

# output sink mode -> "kafka" for normal ingestion, otherwise the program uses the console to output the feed entities.
SINK_MODE = "kafka"
