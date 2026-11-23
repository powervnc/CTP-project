"""Static GTFS timetable: when each trip is *scheduled* to be at each of its stops.

The realtime feed only predicts when buses will arrive; comparing that with this timetable tells us the delay.
"""
import sys
import zipfile
from dataclasses import dataclass, field
from datetime import datetime
from zoneinfo import ZoneInfo

from gtfs_helpers import download_gtfs, parse_gtfs_time, read_csv, service_day_origin

SERVICE_DAYS = {'LV': 'Mon-Fri', 'S': 'Saturday', 'D': 'Sunday'}  # service_id codes
GTFS_URL = 'https://external.gtfs.ro/cluj/CLUJ.zip'


@dataclass(frozen=True, slots=True)
class StopTime:
    sequence: int  # position of the stop within the trip, from 0
    stop_id: str
    arrival: str  # scheduled 'HH:MM:SS'; can go past 24:00:00 for trips running after midnight

    def scheduled_at(self, start_date: str, tz: ZoneInfo) -> int:
        """Scheduled arrival as Unix time, for the trip running on service day start_date ('YYYYMMDD') in tz."""
        return service_day_origin(start_date, tz) + parse_gtfs_time(self.arrival)

    def __str__(self) -> str:
        return f'#{self.sequence:<2}  stop {self.stop_id:<4}  {self.arrival}'


@dataclass(slots=True)
class Trip:
    """One scheduled journey of a line, e.g. line 28B towards VIVO, the Saturday 12:40 departure."""
    trip_id: str
    route_id: str  # internal route code, as in the realtime feed
    line: str  # public line name, e.g. '28B' (routes.txt); usually differs from route_id
    headsign: str  # destination shown on the bus
    direction: int  # 0 or 1
    service: str  # which days it runs: a calendar.txt service_id, e.g. 'S'
    stops: dict[int, StopTime] = field(default_factory=dict)  # by stop sequence
    # Frequency-based trips (frequencies.txt) run "a bus every N seconds": their stop times are only a
    # template for one run, not a schedule, so they have no delay.
    headway_secs: int | None = None

    @property
    def departs(self) -> str | None:
        """Scheduled time at the first stop."""
        return self.stops[min(self.stops)].arrival if self.stops else None

    def __str__(self) -> str:
        service = SERVICE_DAYS.get(self.service, self.service)
        when = f'every {self.headway_secs // 60} min' if self.headway_secs else f'departs {self.departs}'
        header = f'{self.trip_id}: line {self.line} → {self.headsign}, {service}, {when}'
        return '\n'.join([header] + [f'  {stop}' for _, stop in sorted(self.stops.items())])


# trip_id -> Trip
Timetable = dict[str, Trip]


def match_trip(timetable: Timetable, trip_id: str) -> tuple[Trip | None, str]:
    """Find the timetable trip for a realtime trip id, and say how it was matched:

    'exact'     - the id is in the timetable
    'frequency' - a headway-based trip: found, but it has no fixed times to compare against
    'none'      - not in the timetable; a rising share of these means the timetable changed since we loaded it
    """
    trip = timetable.get(trip_id)
    if trip is None:
        return None, 'none'
    if trip.headway_secs is not None:
        return trip, 'frequency'
    return trip, 'exact'


def load_timetable(z: zipfile.ZipFile) -> Timetable:
    """Build every trip with its scheduled stops from a static GTFS zip."""
    route_id_to_route_short_name = {r['route_id']: r['route_short_name'] for r in read_csv(z, 'routes.txt')}
    timetable: Timetable = {}
    for r in read_csv(z, 'trips.txt'):
        timetable[r['trip_id']] = Trip(r['trip_id'], r['route_id'], route_id_to_route_short_name[r['route_id']],
                                       r['trip_headsign'], int(r['direction_id']), r['service_id'])
    for r in read_csv(z, 'stop_times.txt'):
        stop = StopTime(int(r['stop_sequence']), r['stop_id'], r['arrival_time'])
        timetable[r['trip_id']].stops[stop.sequence] = stop
    if 'frequencies.txt' in z.namelist():  # optional in GTFS
        for r in read_csv(z, 'frequencies.txt'):
            timetable[r['trip_id']].headway_secs = int(r['headway_secs'])
    return timetable


def load_stop_names(z: zipfile.ZipFile) -> dict[str, str]:
    """stop_id -> stop name (stops.txt)."""
    return {r['stop_id']: r['stop_name'] for r in read_csv(z, 'stops.txt')}


def load_timezone(z: zipfile.ZipFile) -> ZoneInfo:
    """The agency's timezone (agency.txt): timetable times are local wall-clock times in it."""
    return ZoneInfo(next(read_csv(z, 'agency.txt'))['agency_timezone'])


def main():
    with download_gtfs(GTFS_URL) as z:
        timetable = load_timetable(z)
        tz = load_timezone(z)

    print(f'{len(timetable)} trips in the timetable, times in {tz}')
    trip_id = sys.argv[1] if len(sys.argv) > 1 else next(iter(timetable))
    start_date = sys.argv[2] if len(sys.argv) > 2 else datetime.now(tz).strftime('%Y%m%d')
    trip = timetable[trip_id]
    print(trip)

    print(f'\nscheduled as Unix time, service day {start_date}:')
    for _, stop in sorted(trip.stops.items()):
        unix = stop.scheduled_at(start_date, tz)
        print(f'  {stop}  →  {unix}  = {datetime.fromtimestamp(unix, tz):%Y-%m-%d %H:%M:%S %Z}')


if __name__ == '__main__':
    main()
