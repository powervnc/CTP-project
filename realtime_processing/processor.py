"""Real-time processing: consume the ingestion topics from Kafka with Quix Streams.

Step 1 (skeleton): subscribe to vehicle positions and trip updates and print one line per record.
Step 2: add each stop's scheduled arrival and delay to trip updates, using the static timetable.
    Why? Because CTP Cluj does not fill the 'delay' field in the feed...
    The enriched trip updates are published to the `trip_delays` topic.
"""
import os
from collections import Counter
from functools import partial
from zoneinfo import ZoneInfo

from quixstreams import Application

from gtfs_helpers import download_gtfs
from static_gtfs import GTFS_URL, Timetable, load_timetable, load_timezone, match_trip

BROKER = os.environ['KAFKA_BOOTSTRAP_SERVERS']
MATCH_REPORT_EVERY = 200  # trip updates between match-rate summaries

match_counts: Counter[str] = Counter()  # how trip updates were matched to the timetable, for the summary line


def with_delays(timetable: Timetable, tz: ZoneInfo, r: dict) -> dict:
    """Add each stop's scheduled arrival and delay (seconds, positive = late) to a trip update.

    The feed never fills in `delay`, so we compute it: predicted arrival - scheduled arrival.
    Both stay None when there is nothing to compare against: the trip isn't in the timetable, it's a
    frequency-based trip, or the stop isn't in the trip. `match` records how the trip was found.
    """
    trip, match = match_trip(timetable, r['trip_id'])
    schedule = trip if match == 'exact' else None  # a frequency trip's stop times are a template, not a schedule
    stops = []
    for s in r['stops']:
        scheduled = None
        delay = None
        stop_time = schedule.stops.get(s['stop_sequence']) if schedule else None
        if stop_time is not None:
            scheduled = stop_time.scheduled_at(r['start_date'], tz)
            if s['arrival_time']:  # the feed may predict only a departure
                delay = s['arrival_time'] - scheduled
        stops.append({**s, 'scheduled_arrival': scheduled, 'delay': delay})
    return {**r, 'stops': stops, 'match': match}


def show_position(r: dict) -> None:
    print(f"[position] bus {r['vehicle_id']:<4} route {r['route_id']:<4} {r['status']:<13} stop {r['stop_id']:<4} "
          f"({r['lat']:.5f}, {r['lon']:.5f}) {r['speed_ms'] * 3.6:3.0f} km/h, reported {r['feed_ts'] - r['ts']}s before feed")


def show_trip_update(r: dict) -> None:
    nxt = r['stops'][0] if r['stops'] else None
    eta = f"next stop {nxt['stop_id']} in {(nxt['arrival_time'] - r['feed_ts']) / 60:.1f} min" if nxt and nxt["arrival_time"] else "no stops"
    delay = f"delay {nxt['delay'] / 60:+.1f} min" if nxt and nxt['delay'] is not None else "delay ?"
    print(f"[trip]     bus {r['vehicle_id']:<4} route {r['route_id']:<4} trip {r['trip_id']}: {eta}, {delay} ({r['match']}), {len(r['stops'])} stops left")

    match_counts[r['match']] += 1
    total = match_counts.total()
    if total % MATCH_REPORT_EVERY == 0:
        print(f"[match]    {total} trip updates: " + ", ".join(f"{k} {v / total:.0%}" for k, v in match_counts.most_common()))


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
    trip_updates = trip_updates.update(show_trip_update)
    # Publish the enriched records for the next layers; the message key (vehicle_id) is kept
    _ = trip_updates.to_topic(app.topic('trip_delays', key_serializer='str', value_serializer='json'))

    app.run()  # runs every dataframe registered above


if __name__ == '__main__':
    main()
