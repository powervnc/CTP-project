"""Console output: a Sink that prints one table per feed poll, with names from the static GTFS added to the ids.

The static GTFS is used for display names only; records themselves stay ids-only.
"""
import csv
import io
import zipfile
from typing import Any, Callable, NamedTuple

import requests
from tabulate import tabulate

from config import STATIC_URL
from parsers import Record


class StaticData(NamedTuple):
    """Static GTFS lookup tables, indexed by id. Used for display names only."""
    routes: dict[str, dict[str, str]]
    trips: dict[str, dict[str, str]]
    stops: dict[str, dict[str, str]]


def load_static() -> StaticData:
    """Download the static GTFS into memory and index the files we need by id."""
    z = zipfile.ZipFile(io.BytesIO(requests.get(STATIC_URL, timeout=60).content))

    def table(name: str, key: str) -> dict[str, dict[str, str]]:
        with z.open(name) as f:
            return {r[key]: r for r in csv.DictReader(io.TextIOWrapper(f, "utf-8-sig"))}

    return StaticData(table("routes.txt", "route_id"), table("trips.txt", "trip_id"), table("stops.txt", "stop_id"))


class Column(NamedTuple):
    title: str
    value: Callable[[Record], object]
    align: str = "left"


def _next_stop(r: Record) -> dict[str, Any] | None:
    return r["stops"][0] if r["stops"] else None


def _eta_minutes(r: Record) -> str:
    stop = _next_stop(r)
    when = stop and (stop["arrival_time"] or stop["departure_time"])
    return f"{(when - r['feed_ts']) / 60:.1f}" if when else "-"


def _clip(text: str | None, width: int) -> str:
    text = text or "-"
    return text if len(text) <= width else text[:width - 1] + "…"


# Only the fields worth reading on a console, per topic (the full record still goes to the sink untouched)
COLUMNS: dict[str, list[Column]] = {
    "vehicle_positions": [
        Column("line", lambda r: r["route_name"]),
        Column("headsign", lambda r: r["headsign"] or "?"),
        Column("bus", lambda r: r["vehicle_id"]),
        Column("status", lambda r: r["status"]),
        Column("stop", lambda r: r["stop_name"]),
        Column("lat", lambda r: f"{r['lat']:.5f}", "right"),
        Column("lon", lambda r: f"{r['lon']:.5f}", "right"),
        Column("km/h", lambda r: f"{r['speed_ms'] * 3.6:.0f}", "right"),
        Column("age s", lambda r: r["feed_ts"] - r["ts"], "right"),
    ],
    "trip_updates": [
        Column("line", lambda r: r["route_name"]),
        Column("headsign", lambda r: r["headsign"] or "?"),
        Column("bus", lambda r: r["vehicle_id"]),
        Column("next stop", lambda r: (_next_stop(r) or {}).get("stop_name", "-")),
        Column("eta min", _eta_minutes, "right"),
        Column("stops left", lambda r: len(r["stops"]), "right"),
    ],
    "service_alerts": [
        Column("id", lambda r: r["alert_id"]),
        Column("effect", lambda r: r["effect"]),
        Column("routes", lambda r: ",".join(r["route_ids"]) or "-"),
        Column("header", lambda r: _clip(r["header"], 60)),
    ],
}


class PrintSink:
    """Prints one table per feed poll, with names from the static GTFS added to the ids."""

    def __init__(self, static: StaticData):
        self.static = static
        self._topic: str | None = None
        self._rows: list[list] = []

    def _stop_name(self, stop_id: str) -> str:
        return self.static.stops.get(stop_id, {}).get("stop_name", stop_id)

    def _with_names(self, record: Record) -> Record:
        named = dict(record)
        if "route_id" in record:
            named["route_name"] = self.static.routes.get(record["route_id"], {}).get("route_short_name",
                                                                                     record["route_id"])
            named["headsign"] = self.static.trips.get(record["trip_id"], {}).get("trip_headsign")
        if "stop_id" in record:
            named["stop_name"] = self._stop_name(record["stop_id"])
        if "stops" in record:
            named["stops"] = [{**s, "stop_name": self._stop_name(s["stop_id"])} for s in record["stops"]]
        return named

    def send(self, topic: str, key: str, record: Record) -> None:
        named = self._with_names(record)
        self._topic = topic
        self._rows.append([c.value(named) for c in COLUMNS[topic]])

    def flush(self) -> None:
        if not self._rows or self._topic is None:
            return
        columns = COLUMNS[self._topic]
        print(tabulate(self._rows, headers=[c.title for c in columns], tablefmt="github",
                       colalign=[c.align for c in columns], disable_numparse=True))
        self._rows.clear()
