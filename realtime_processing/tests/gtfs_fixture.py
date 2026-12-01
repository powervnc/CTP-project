"""A tiny static GTFS zip built in memory, shaped like Cluj's data, so tests don't need the network."""
import io
import zipfile
from datetime import datetime
from zoneinfo import ZoneInfo

TZ = ZoneInfo('Europe/Bucharest')

FILES = {
    # '﻿' is the byte-order mark Cluj's files start with; read_csv must strip it from the first column name
    'agency.txt': '﻿agency_id,agency_name,agency_timezone\n2,CTP Cluj,Europe/Bucharest\n',
    'routes.txt': 'route_id,route_short_name\n20,28B\n183,A1\n',
    'trips.txt': (
        'route_id,service_id,trip_id,trip_headsign,direction_id\n'
        '20,S,20_1_S_6_1240,VIVO Sosire,1\n'
        '20,S,20_1_S_5_1235,VIVO Sosire,1\n'  # the run 5 min earlier, same line and direction
        '20,S,20_0_S_18_2350,P-ța M.Viteazu Sosire,0\n'  # runs past midnight
        '183,S,183_0_S_freq,Aeroport Terminal,0\n'  # frequency-based
    ),
    'stop_times.txt': (
        'trip_id,arrival_time,departure_time,stop_id,stop_sequence\n'
        '20_1_S_6_1240,12:40:00,12:40:00,70,0\n'
        '20_1_S_6_1240,13:29:00,13:29:00,211,8\n'
        '20_1_S_5_1235,12:35:00,12:35:00,70,0\n'
        '20_1_S_5_1235,13:24:00,13:24:00,211,8\n'
        '20_0_S_18_2350,23:50:00,23:50:00,10,0\n'
        '20_0_S_18_2350,24:10:00,24:10:00,11,1\n'
        '183_0_S_freq,08:00:00,08:00:00,742,0\n'
        '183_0_S_freq,08:03:00,08:03:00,224,1\n'
    ),
    'frequencies.txt': 'trip_id,start_time,end_time,headway_secs,exact_times\n183_0_S_freq,08:00:00,23:30:00,3600,0\n',
    'stops.txt': (
        'stop_id,stop_name\n'
        '70,Polus Center\n211,Peana\n10,P-ța M. Viteazul\n11,Memorandumului\n742,Aeroport Terminal\n224,Central\n'
    ),
}


def make_gtfs_zip(without: tuple[str, ...] = ()) -> zipfile.ZipFile:
    """The fixture zip, optionally leaving some files out."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w') as z:
        for name, content in FILES.items():
            if name not in without:
                z.writestr(name, content)
    return zipfile.ZipFile(buffer)


def local(*args: int) -> int:
    """Unix time of a local Cluj wall-clock time, e.g. local(2026, 11, 21, 13, 29)."""
    return int(datetime(*args, tzinfo=TZ).timestamp())
