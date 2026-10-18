import time

import requests
from google.transit import gtfs_realtime_pb2

BASE = "https://cluj-rt-feed.gtfs.ro/"
FEEDS = ["vehiclePositions", "tripUpdates", "serviceAlerts"]
INTERVAL = 10  # seconds


def fetch(name):
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.ParseFromString(requests.get(BASE + name, timeout=15).content)
    return msg


def describe(e):
    if e.HasField("vehicle"):
        v = e.vehicle
        return (f"route={v.trip.route_id} trip={v.trip.trip_id} vehicle={v.vehicle.label or v.vehicle.id} "
                f"pos=({v.position.latitude:.5f}, {v.position.longitude:.5f}) speed={v.position.speed:.1f}")
    if e.HasField("trip_update"):
        t = e.trip_update
        return (f"route={t.trip.route_id} trip={t.trip.trip_id} vehicle={t.vehicle.label or t.vehicle.id} "
                f"stops={len(t.stop_time_update)}")
    a = e.alert
    return f"{a.header_text.translation[0].text if a.header_text.translation else a}"


def main():
    while True:
        for name in FEEDS:
            try:
                msg = fetch(name)
            except Exception as ex:
                print(f"[{name}] error: {ex}")
                continue
            print(f"\n=== {name} @ {time.strftime('%H:%M:%S', time.localtime(msg.header.timestamp))}: {len(msg.entity)} entities")
            for e in msg.entity:
                print(" ", describe(e))
        time.sleep(INTERVAL)


if __name__ == '__main__':
    main()
