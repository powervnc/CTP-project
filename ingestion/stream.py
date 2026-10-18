import csv
import io
import time
import zipfile

import requests
from google.transit import gtfs_realtime_pb2

STATIC_URL = "https://external.gtfs.ro/cluj/CLUJ.zip"
BASE = "https://cluj-rt-feed.gtfs.ro/"
FEEDS = ["vehiclePositions", "tripUpdates", "serviceAlerts"]
INTERVAL = 10  # seconds
STATUS = gtfs_realtime_pb2.VehiclePosition.VehicleStopStatus.Name


def load_static():
    """Download the static GTFS into memory and index the files we need by id."""
    z = zipfile.ZipFile(io.BytesIO(requests.get(STATIC_URL, timeout=60).content))

    def table(name, key):
        with z.open(name) as f:
            return {r[key]: r for r in csv.DictReader(io.TextIOWrapper(f, "utf-8-sig"))}

    return table("routes.txt", "route_id"), table("trips.txt", "trip_id"), table("stops.txt", "stop_id")


ROUTES = TRIPS = STOPS = {}  # filled by main()


def trip_label(trip):
    line = ROUTES.get(trip.route_id, {}).get("route_short_name", trip.route_id)
    headsign = TRIPS.get(trip.trip_id, {}).get("trip_headsign", "?")
    return f"line {line:<4} -> {headsign}"


def stop_name(stop_id):
    return STOPS.get(stop_id, {}).get("stop_name", stop_id)


def fetch(name):
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.ParseFromString(requests.get(BASE + name, timeout=15).content)
    return msg


def describe(e, now):
    if e.HasField("vehicle"):
        v = e.vehicle
        return (f"{trip_label(v.trip)} | bus {v.vehicle.id}: {STATUS(v.current_status)} '{stop_name(v.stop_id)}', "
                f"pos=({v.position.latitude:.5f}, {v.position.longitude:.5f}), "
                f"{v.position.speed * 3.6:.0f} km/h, updated {now - v.timestamp}s ago")
    if e.HasField("trip_update"):
        t = e.trip_update
        nxt = t.stop_time_update[0]
        return (f"{trip_label(t.trip)} | bus {t.vehicle.id}: next '{stop_name(nxt.stop_id)}' "
                f"in {(nxt.arrival.time - now) / 60:.1f} min, {len(t.stop_time_update)} stops left")
    a = e.alert
    return a.header_text.translation[0].text if a.header_text.translation else str(a)


def main():
    global ROUTES, TRIPS, STOPS
    ROUTES, TRIPS, STOPS = load_static()
    while True:
        for name in FEEDS:
            try:
                msg = fetch(name)
            except Exception as ex:
                print(f"[{name}] error: {ex}")
                continue
            now = msg.header.timestamp
            print(f"\n=== {name} @ {time.strftime('%H:%M:%S', time.localtime(now))}: {len(msg.entity)} entities")
            for e in msg.entity:
                print(" ", describe(e, now))
        time.sleep(INTERVAL)


if __name__ == '__main__':
    main()
