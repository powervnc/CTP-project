"""Real-time processing: consume the ingestion topics from Kafka with Quix Streams.

Step 1 (skeleton): subscribe to vehicle positions and trip updates and print one line per record.
Step 2: add derived fields to vehicle positions: speed in km/h, how old the position is, moving or stopped,
    and the line name, destination and stop name from the static GTFS.
    The enriched positions are published to the `vehicle_states` topic.
Step 3: add each stop's scheduled arrival and delay to trip updates, using the static timetable.
    Why? Because CTP Cluj does not fill the 'delay' field in the feed...
    The enriched trip updates are published to the `trip_delays` topic.
Step 4: detect when buses actually arrived at stops: a stop drops off a bus's trip update when the bus gets there.
    Stateful: each bus's previous trip update is kept in Quix's state store.
    The arrivals, with their actual delay, are published to the `stop_arrivals` topic.
Step 5: our own arrival predictions, published to the `our_trip_delays` topic in the same shape as `trip_delays`,
    so both can be shown and scored the same way. For now they copy CTP's predictions.
"""

import os, threading, datetime, copy
from collections import Counter
from functools import partial
from zoneinfo import ZoneInfo

from quixstreams import Application, State
from redis import Redis

from gtfs_helpers import download_gtfs
from static_gtfs import GTFS_URL, Timetable, load_stop_names, load_timetable, load_timezone, match_trip
from db_connect import connect


BROKER = os.environ['KAFKA_BOOTSTRAP_SERVERS']

# configurable from env
STALE_AFTER_S = int(os.environ.get('STALE_AFTER_S', 300))  # a position reported longer ago no longer says where the bus is
MOVING_MIN_KMH = float(os.environ.get('MOVING_MIN_KMH', 3))  # GPS speed is either 0 or a real speed; this ignores jitter

S_STORAGE_CONNECTION = Redis(host='speed-storage', port=6379, decode_responses=True)

# These should not be separated, but since the incoming streams are separated, so will these
positions = {}
trips = {}

match_counts: Counter[str] = Counter()  # how trip updates were matched to the timetable, for the summary line

DB_CONNECTION = connect() # connection to the analythical database
arrival_accumulator = [dict(), dict()];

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


def with_vehicle_state(r: dict) -> dict:
    """Add derived fields to a vehicle position: speed in km/h, how old the position is, and whether the bus moves.

    `age_s` is how long before the feed was generated the bus last reported. Ingestion only resends a bus when
    its data changes, so old positions mostly show up right after ingestion starts; a bus that goes silent
    stops producing records rather than producing stale ones.
    """
    speed_kmh = round(r['speed_ms'] * 3.6, 1)
    age_s = r['feed_ts'] - r['ts']
    return {**r, 'speed_kmh': speed_kmh, 'age_s': age_s,
            'stale': age_s > STALE_AFTER_S, 'moving': speed_kmh >= MOVING_MIN_KMH}


def with_names(timetable: Timetable, stop_names: dict[str, str], r: dict) -> dict:
    """Add the public line name, direction, destination and stop names to a vehicle position or trip update (None when unknown).

    A vehicle position has one stop (`stop_id`); a trip update has a list of upcoming `stops`, each gets its name.
    """
    trip = timetable.get(r['trip_id'])  # not match_trip: frequency trips have a line and destination too
    named = {**r, 'line': trip.line if trip else None, 'direction': trip.direction if trip else None,
             'headsign': trip.headsign if trip else None}
    if 'stop_id' in r:
        named['stop_name'] = stop_names.get(r['stop_id'])
    if 'stops' in r:
        named['stops'] = [{**s, 'stop_name': stop_names.get(s['stop_id'])} for s in r['stops']]
    return named


def detect_arrivals(previous: dict | None, r: dict) -> tuple[dict | None, list[dict]]:
    """Find the stops a bus actually arrived at since its previous trip update.

    A stop drops off the trip update's list of upcoming stops when the bus gets there, so every stop still listed last
    time but missing now was reached in between.
    We time it at this update; `window_s` says how much earlier it could have been.

    `previous` is the state returned for this bus's previous trip update (None for its first one).
    Returns the state to keep for the next update and the arrivals found.
    """
    if r['match'] != 'exact' or not r['stops']:
        # A frequency trip's id is shared by all its runs, so the feed lists two runs of one bus under one id
        return None, []
    trip = {k: r[k] for k in ('trip_id', 'start_date', 'route_id', 'direction', 'line', 'headsign')}
    current = {**trip, 'feed_ts': r['feed_ts'], 'stops': r['stops']}
    if previous is None:
        return current, []
    first = r['stops'][0]['stop_sequence']
    if (previous['trip_id'], previous['start_date']) == (r['trip_id'], r['start_date']):
        if first < previous['stops'][0]['stop_sequence']:
            return previous, []  # the feed briefly lists a stop again that the bus already reached
    elif (previous['route_id'], previous['direction'], previous['start_date']) != (r['route_id'], r['direction'], r['start_date']):
        return current, []  # a new run: nothing to compare with yet
    # Same trip, or CTP re-matched the bus mid-route to another trip of the same line and direction: the run carries on.
    # A new run in the same direction starts from an earlier stop, so it finds nothing passed and just starts over.
    window_s = r['feed_ts'] - previous['feed_ts']
    arrivals = []
    for s in previous['stops']:
        if s['stop_sequence'] < first:
            delay = r['feed_ts'] - s['scheduled_arrival'] if s['scheduled_arrival'] else None
            arrivals.append({
                'vehicle_id': r['vehicle_id'], **{k: previous[k] for k in trip},  # the trip the stop was last listed under
                'stop_sequence': s['stop_sequence'], 'stop_id': s['stop_id'], 'stop_name': s['stop_name'],
                'arrived_at': r['feed_ts'], 'window_s': window_s,
                'scheduled_arrival': s['scheduled_arrival'], 'delay': delay,
            })
    return current, arrivals


def find_arrivals(r: dict, state: State) -> list[dict]:
    """detect_arrivals with its state kept by Quix: `state` belongs to the message key, i.e. to this bus."""
    current, arrivals = detect_arrivals(state.get('last_update'), r)
    if current is None:
        state.delete('last_update')
    else:
        state.set('last_update', current)
    return arrivals


def predict_arrivals(r: dict) -> dict:
    """Our own prediction of when the bus arrives at each of its upcoming stops, in the same shape as trip_delays.

    For now it copies CTP's prediction (CTP keeps the bus's current delay for all its remaining stops);
    our own model replaces that one line. The delay is recomputed from whatever we predict.
    """
    stops = []
    for s in r['stops']:
        predicted = s['arrival_time']  # TODO: CTP's prediction
        delay = predicted - s['scheduled_arrival'] if predicted and s['scheduled_arrival'] else None
        stops.append({**s, 'arrival_time': predicted, 'delay': delay})
    return {**r, 'stops': stops}


def show_position(r: dict) -> None:
    motion = 'moving' if r['moving'] else 'stopped'
    stale = ' (stale)' if r['stale'] else ''
    print(f"[position] bus {r['vehicle_id']:<4} line {r['line'] or '?':<4} → {r['headsign'] or '?'}: "
          f"{r['status']} '{r['stop_name'] or r['stop_id']}' ({r['lat']:.5f}, {r['lon']:.5f}) "
          f"{r['speed_kmh']:.0f} km/h {motion}, {r['age_s']}s old{stale}")


def show_trip_update(r: dict) -> None:
    nxt = r['stops'][0] if r['stops'] else None
    eta = f"next stop '{nxt['stop_name'] or nxt['stop_id']}' in {(nxt['arrival_time'] - r['feed_ts']) / 60:.1f} min" if nxt and nxt["arrival_time"] else "no stops"
    delay = f"delay {nxt['delay'] / 60:+.1f} min" if nxt and nxt['delay'] is not None else "delay ?"
    print(f"[trip]     bus {r['vehicle_id']:<4} line {r['line'] or '?':<4} → {r['headsign'] or '?'}: {eta}, {delay} ({r['match']}), {len(r['stops'])} stops left")


def show_arrival(r: dict) -> None:
    delay = f"delay {r['delay'] / 60:+.1f} min" if r['delay'] is not None else "delay ?"
    print(f"[arrival]  bus {r['vehicle_id']:<4} line {r['line'] or '?':<4} → {r['headsign'] or '?'}: "
          f"reached #{r['stop_sequence']} '{r['stop_name'] or r['stop_id']}', {delay} (within {r['window_s']}s)")


def update_speed_storage_position(r: dict):
    """Updates the position of the trips in the speed storage 
    The info for line can be found at the key <line_name>_position
    The format is:
    [
        {
            \"vehicle_id\":...,
            \"ts\":...,
            \"stops_with_delays\": [
                {
                    \"vehicle_id\": ..., 
                    \"ts\": ..., 
                    \"speed_kmh\": ...,
                    \"lat\": ...,
                    \"lon\": ...,
                    \"current_stop_name\": \"...\",
                    \"status\": \"...\" 
                }
            ]
        }, ...
    ],
    ...
    """
    global trips
    route = r['line']
    vehicle_id = int(r['vehicle_id'])

    new_val = {
        'vehicle_id': vehicle_id, 
        'ts': r['ts'], 
        'speed_kmh': r['speed_kmh'],
        'lat': r['lat'],
        'lon': r['lon'],
        'current_stop_name': r['stop_name'],
        'status': r['status']
    }

    if route not in positions:
        positions[route] = [] 

    i = 0
    while i < len(positions[route]) and positions[route][i]['vehicle_id'] != vehicle_id:
        i += 1

    if i == len(positions[route]):
        positions[route].append(new_val) 
    else:
        positions[route][i] = new_val 
        
    S_STORAGE_CONNECTION.json().set(f"{route}_position", ".", positions[route])


def update_speed_storage_trip(r: dict):
    """Updates the trip info in the speed storage 
    The info for line can be found at the key <line_name>_trip
    The format is:
    [
        {
            \"vehicle_id\":...,
            \"ts\":...,
            \"stops_with_delays\":[
                {
                    \"stop_id\":\"...\",
                    \"stop_name\":\"...\",
                    \"stop_sequence\":...,
                    \"scheduled_arrival\":...,
                    \"delay\":...
                }
            ]
        }, ...
    ],
    ...
    """
    global trips
    route = r['line']
    vehicle_id = int(r['vehicle_id'])

    new_val = {
        'vehicle_id': vehicle_id, 
        'ts': r['ts'], 
        'stops_with_delays': [
            {
                'stop_id': d['stop_id'],
                'stop_name': d['stop_name'],
                'stop_sequence': d['stop_sequence'],
                'scheduled_arrival': d['scheduled_arrival'],
                'delay': d['delay'],
            } 
            for d in r['stops']
        ] 
        # needs our estimation as well
    }

    if route not in trips:
        trips[route] = [] 
    i = 0
    while i < len(trips[route]) and trips[route][i]['vehicle_id'] != vehicle_id:
        i += 1

    if i == len(trips[route]):
        trips[route].append(new_val) 
    else:
        trips[route][i] = new_val
        
    print(f"we set {route}_trip") 
    S_STORAGE_CONNECTION.json().set(f"{route}_trip", ".", trips[route])


def accumulate_arrival(r: dict, accumulator: dict):
    route_id = int(r['route_id'])
    if route_id not in accumulator:
        accumulator[route_id] = dict()
        accumulator[route_id]['name'] = r['line']
    stop_id = int(r['stop_id'])
    if stop_id not in accumulator[route_id]:
        accumulator[route_id][stop_id] = (r['delay'], 1, r['stop_name']) if r['delay'] is not None else (0, 0, r['stop_name'])
    elif r['delay'] is not None:
        accumulator[route_id][stop_id] = (accumulator[route_id][stop_id][0] + r['delay'], accumulator[route_id][stop_id][1] + 1, r['stop_name'])


def accumulate_their_arrival(r: dict):
    global arrival_accumulator
    accumulate_arrival(r, arrival_accumulator[0])


def accumulate_our_arrival(r: dict):
    global arrival_accumulator
    accumulate_arrival(r, arrival_accumulator[1])


def update_database_for_day(datestr: str):
    global arrival_accumulator
    with DB_CONNECTION.cursor() as cur:
        for accumulator, delay_table_str in ((arrival_accumulator[0], "delay"), (arrival_accumulator[1], "our_delay")):
            for route_id in accumulator:
                cur.execute("SELECT 1 FROM route WHERE id=%s", (route_id,))
                if cur.fetchone() is None:
                    cur.execute("INSERT INTO route(id, name) VALUES(%s, %s)", (route_id, accumulator[route_id]['name']))
                    cur.execute("SELECT * FROM route WHERE id=%s", (route_id,))
                for stop_id in accumulator[route_id]:
                    stop_info = accumulator[route_id][stop_id]
                    if stop_id == 'name':
                        continue
                    cur.execute("SELECT 1 FROM stop WHERE id=%s", (stop_id,))
                    if cur.fetchone() is None:
                        cur.execute("INSERT INTO stop(id, name) VALUES(%s, %s)", (stop_id, stop_info[2]))
                    delay = stop_info[0] / stop_info[1] if stop_info[1] != 0 else 0
                    cur.execute(f"INSERT INTO {delay_table_str}(date, delay, rid, sid) VALUES(%s, %s, %s, %s) " + 
                                 "ON CONFLICT (rid, sid, date) DO UPDATE SET delay=%s", (datestr, delay, route_id, stop_id, delay));
                    accumulator[route_id][stop_id] = (0, 0, stop_info[2])
            DB_CONNECTION.commit()


def update_database_daily():
    update_database_for_day(str(datetime.date.today()))
    threading.Timer(24 * 3600, update_database_daily).start()


def update_database():
    # band aid solution that duplicates todays data to the previous 6 days
    global arrival_accumulator
    with DB_CONNECTION.cursor() as cur:
        cur.execute("SELECT 1 FROM delay")
        if cur.fetchone() is None:
            for prev_date in (datetime.date.today() - datetime.timedelta(n + 1) for n in range(6)):
                arrival_accumulator_copy = copy.deepcopy(arrival_accumulator)
                update_database_for_day(str(prev_date))
                arrival_accumulator = arrival_accumulator_copy

    update_database_daily()


def main() -> None:
    app = Application(
        broker_address=BROKER,
        consumer_group='realtime-processing',
        auto_offset_reset='latest',  # a fresh consumer group starts at live data, not the whole topic history
    )
    with download_gtfs(GTFS_URL) as z:  # once at startup: the timetable doesn't change while we run
        timetable = load_timetable(z)
        tz = load_timezone(z)
        stop_names = load_stop_names(z)

    # Ingestion writes string keys (vehicle_id) and JSON values
    positions = app.dataframe(app.topic('vehicle_positions', key_deserializer='str'))
    positions = positions.apply(with_vehicle_state)
    positions = positions.apply(partial(with_names, timetable, stop_names))
    positions = positions.update(show_position)
    positions = positions.update(update_speed_storage_position)
    # Publish the enriched positions for the next layers; the message key (vehicle_id) is kept
    _ = positions.to_topic(app.topic('vehicle_states', key_serializer='str', value_serializer='json'))

    trip_updates = app.dataframe(app.topic('trip_updates', key_deserializer='str'))
    trip_updates = trip_updates.apply(partial(with_delays, timetable, tz))
    trip_updates = trip_updates.apply(partial(with_names, timetable, stop_names))
    trip_updates = trip_updates.update(show_trip_update)
    trip_updates = trip_updates.update(update_speed_storage_trip)
    # Publish the enriched records for the next layers; the message key (vehicle_id) is kept
    _ = trip_updates.to_topic(app.topic('trip_delays', key_serializer='str', value_serializer='json'))

    # A branch with our own predictions for the same buses and stops, in the same shape as trip_delays
    our_trip_updates = trip_updates.apply(predict_arrivals)
    _ = our_trip_updates.to_topic(app.topic('our_trip_delays', key_serializer='str', value_serializer='json'))

    # A branch of the enriched trip updates: each update gives zero, one or more arrivals, one message each
    arrivals = trip_updates.apply(find_arrivals, stateful=True, expand=True)
    arrivals = arrivals.update(show_arrival)
    arrivals = arrivals.update(accumulate_their_arrival)
    # should also accumulate ours as well, but for that we need some stuff
    _ = arrivals.to_topic(app.topic('stop_arrivals', key_serializer='str', value_serializer='json'))

    threading.Timer(3600, update_database).start()

    app.run()  # runs every dataframe registered above


if __name__ == '__main__':
    main()
