"""Small GTFS utilities: reading files from the static zip and turning timetable times into Unix time."""
import csv
import io
import urllib.request
import zipfile
from datetime import datetime
from zoneinfo import ZoneInfo


def download_gtfs(url: str) -> zipfile.ZipFile:
    """Download a static GTFS zip into memory. Use it as context manager."""
    with urllib.request.urlopen(url, timeout=60) as response:
        return zipfile.ZipFile(io.BytesIO(response.read()))


def read_csv(z: zipfile.ZipFile, name: str) -> csv.DictReader:
    """Rows of one GTFS file inside the zip, as dicts keyed by column name."""
    return csv.DictReader(io.TextIOWrapper(z.open(name), 'utf-8-sig'))


def parse_gtfs_time(hms: str) -> int:
    """'13:29:00' -> seconds since the start of the service day (48540).

    Not datetime.strptime: GTFS allows hours past 24 ('24:10:00' = 00:10 the next morning, same service day).
    """
    h, m, s = hms.split(':')
    return int(h) * 3600 + int(m) * 60 + int(s)


def service_day_origin(start_date: str, tz: ZoneInfo) -> int:
    """Unix time that GTFS times on this service day ('YYYYMMDD') count from.

    GTFS defines it as noon minus 12 hours rather than midnight: that keeps '08:00:00' meaning 08:00 on the
    wall clock even on the days the clocks change.
    """
    noon = datetime(int(start_date[:4]), int(start_date[4:6]), int(start_date[6:]), 12, tzinfo=tz)
    return int(noon.timestamp()) - 12 * 3600
