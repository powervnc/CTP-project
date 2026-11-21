"""Static GTFS timetable: when each trip is *scheduled* to be at each of its stops.

The realtime feed only predicts when buses will arrive; comparing that with this timetable tells us the delay.
"""
import csv
import io
import sys
import urllib.request
import zipfile
from dataclasses import dataclass, field

SERVICE_DAYS = {'LV': 'Mon-Fri', 'S': 'Saturday', 'D': 'Sunday'}  # service_id codes


@dataclass(frozen=True, slots=True)
class StopTime:
    sequence: int  # position of the stop within the trip, from 0
    stop_id: str
    arrival: str  # scheduled 'HH:MM:SS'; can go past 24:00:00 for trips running after midnight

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

    @property
    def departs(self) -> str | None:
        """Scheduled time at the first stop."""
        return self.stops[min(self.stops)].arrival if self.stops else None

    def __str__(self) -> str:
        service = SERVICE_DAYS.get(self.service, self.service)
        header = f'{self.trip_id}: line {self.line} → {self.headsign}, {service}, departs {self.departs}'
        return '\n'.join([header] + [f'  {stop}' for _, stop in sorted(self.stops.items())])


# trip_id -> Trip
Timetable = dict[str, Trip]


def load_timetable(url: str = 'https://external.gtfs.ro/cluj/CLUJ.zip') -> Timetable:
    """Download the static GTFS zip into memory and build every trip with its scheduled stops."""
    with urllib.request.urlopen(url, timeout=60) as response:
        z = zipfile.ZipFile(io.BytesIO(response.read()))

    def rows(name: str) -> csv.DictReader:
        return csv.DictReader(io.TextIOWrapper(z.open(name), 'utf-8-sig'))

    route_id_to_route_short_name = {r['route_id']: r['route_short_name'] for r in rows('routes.txt')}
    timetable: Timetable = {}
    for r in rows('trips.txt'):
        timetable[r['trip_id']] = Trip(r['trip_id'], r['route_id'], route_id_to_route_short_name[r['route_id']],
                                       r['trip_headsign'], int(r['direction_id']), r['service_id'])
    for r in rows('stop_times.txt'):
        stop = StopTime(int(r['stop_sequence']), r['stop_id'], r['arrival_time'])
        timetable[r['trip_id']].stops[stop.sequence] = stop
    return timetable


def main():
    timetable = load_timetable()
    print(f'{len(timetable)} trips in the timetable')
    trip_id = sys.argv[1] if len(sys.argv) > 1 else next(iter(timetable))
    print(timetable[trip_id])


if __name__ == '__main__':
    main()
