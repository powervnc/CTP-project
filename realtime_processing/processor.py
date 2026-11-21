"""Real-time processing: consume the ingestion topics from Kafka with Quix Streams.

Step 1 (skeleton): subscribe to vehicle positions and trip updates and print one line per record.
Step 2: add each stop's scheduled arrival and delay to trip updates, using the static timetable.
    Why? Because CTP Cluj does not fill the 'delay' field in the feed...
"""
import os
from functools import partial
from zoneinfo import ZoneInfo

from quixstreams import Application

from gtfs_helpers import download_gtfs
from static_gtfs import GTFS_URL, Timetable, load_timetable, load_timezone

BROKER = os.environ['KAFKA_BOOTSTRAP_SERVERS']


def with_delays(timetable: Timetable, tz: ZoneInfo, r: dict) -> dict:
    """Add each stop's scheduled arrival and delay (seconds, positive = late) to a trip update.

    The feed never fills in `delay`, so we compute it: predicted arrival - scheduled arrival.
    Both stay None when the trip or stop isn't in the timetable.
    """
    trip = timetable.get(r['trip_id'])
    stops = []
    for s in r['stops']:
        stop_time = trip.stops.get(s['stop_sequence']) if trip else None
        scheduled = stop_time.scheduled_at(r['start_date'], tz) if stop_time else None
        delay = s['arrival_time'] - scheduled if scheduled is not None and s['arrival_time'] else None
        stops.append({**s, 'scheduled_arrival': scheduled, 'delay': delay})
    return {**r, 'stops': stops}


def show_position(r: dict) -> None:
    print(f"[position] bus {r['vehicle_id']:<4} route {r['route_id']:<4} {r['status']:<13} stop {r['stop_id']:<4} "
          f"({r['lat']:.5f}, {r['lon']:.5f}) {r['speed_ms'] * 3.6:3.0f} km/h, reported {r['feed_ts'] - r['ts']}s before feed")


def show_trip_update(r: dict) -> None:
    nxt = r['stops'][0] if r['stops'] else None
    eta = f"next stop {nxt['stop_id']} in {(nxt['arrival_time'] - r['feed_ts']) / 60:.1f} min" if nxt and nxt["arrival_time"] else "no stops"
    delay = f"delay {nxt['delay'] / 60:+.1f} min" if nxt and nxt['delay'] is not None else "delay ?"
    print(f"[trip]     bus {r['vehicle_id']:<4} route {r['route_id']:<4} trip {r['trip_id']}: {eta}, {delay}, {len(r['stops'])} stops left")


def main() -> None:
    app = Application(
        broker_address=BROKER,
        consumer_group='realtime-processing',
        auto_offset_reset='latest',  # a fresh consumer group starts at live data, not the whole topic history
    )
    # Ingestion writes string keys (vehicle_id) and JSON values
    positions = app.dataframe(app.topic('vehicle_positions', key_deserializer='str'))
    _ = positions.update(show_position)

    with download_gtfs(GTFS_URL) as z:  # once at startup: the timetable doesn't change while we run
        timetable = load_timetable(z)
        tz = load_timezone(z)
    trip_updates = app.dataframe(app.topic('trip_updates', key_deserializer='str'))
    trip_updates = trip_updates.apply(partial(with_delays, timetable, tz))
    _ = trip_updates.update(show_trip_update)

    app.run()  # runs every dataframe registered above


if __name__ == '__main__':
    main()
