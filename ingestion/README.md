# Ingestion layer

Polls the Cluj public transport GTFS-Realtime feeds (vehicle positions, trip updates, service alerts) every
10 seconds, turns each entity into a plain JSON-serialisable record and hands it to a sink.
The default sink prints a table per feed to the console, with route, headsign and stop names looked up
from the [static GTFS](https://external.gtfs.ro/cluj/CLUJ.zip).

## How to run

### With Docker

```bash
docker build -t ctp-ingestion .
docker run --rm ctp-ingestion
```

Stop with `Ctrl+C`.

### Locally

Install the `uv` package manager (Python 3.13 is fetched automatically).

```bash
uv run stream.py
```

## Code layout

| File         | Role                                                                 |
|--------------|----------------------------------------------------------------------|
| `stream.py`  | Polling loop, `fetch()` and the `Sink` interface                     |
| `parsers.py` | Protobuf entity -> record (ids only, times as epoch seconds)         |
| `console.py` | `PrintSink` (table output) and the static GTFS lookup used for names |
| `config.py`  | URLs, poll interval, feed -> topic names, message key fields         |

## Dependencies

Python 3.13 and all package versions are pinned (`pyproject.toml`, `uv.lock`). After changing dependencies,
run `uv lock` and commit `uv.lock`, because the Docker build installs from it with `--frozen`.
