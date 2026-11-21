"""Real-time processing: consume the ingestion topics from Kafka with Quix Streams.

Step 1 (skeleton): subscribe to vehicle positions and trip updates and print one line per record.
"""
import os
from quixstreams import Application

BROKER = os.environ['KAFKA_BOOTSTRAP_SERVERS']


def show_position(r: dict) -> None:
    print(f"[position] bus {r['vehicle_id']:<4} route {r['route_id']:<4} {r['status']:<13} stop {r['stop_id']:<4} "
          f"({r['lat']:.5f}, {r['lon']:.5f}) {r['speed_ms'] * 3.6:3.0f} km/h, reported {r['feed_ts'] - r['ts']}s before feed")


def show_trip_update(r: dict) -> None:
    nxt = r['stops'][0] if r['stops'] else None
    eta = f"next stop {nxt['stop_id']} in {(nxt['arrival_time'] - r['feed_ts']) / 60:.1f} min" if nxt and nxt["arrival_time"] else "no stops"
    print(f"[trip]     bus {r['vehicle_id']:<4} route {r['route_id']:<4} trip {r['trip_id']}: {eta}, {len(r['stops'])} stops left")


def main() -> None:
    app = Application(
        broker_address=BROKER,
        consumer_group='realtime-processing',
        auto_offset_reset='latest',  # a fresh consumer group starts at live data, not the whole topic history
    )
    # Ingestion writes string keys (vehicle_id) and JSON values
    positions = app.dataframe(app.topic('vehicle_positions', key_deserializer='str'))
    _ = positions.update(show_position)

    trip_updates = app.dataframe(app.topic('trip_updates', key_deserializer='str'))
    _ = trip_updates.update(show_trip_update)

    app.run()  # runs every dataframe registered above


if __name__ == '__main__':
    main()
