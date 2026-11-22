# Ingestion layer

Polls the Cluj public transport GTFS-Realtime feeds (vehicle positions, trip updates, service alerts) every
10 seconds, turns each entity into a plain JSON-serialisable record and hands it to a single (console or kafka sink).
The console sink can print route, headsign and stop names looked up from the
[static GTFS](https://external.gtfs.ro/cluj/CLUJ.zip).

## How to run

### With Docker

The services are defined in the repository root's `compose.yaml`. From the repository root:

```bash
docker compose up --build broker ingestion
```

Stop with `Ctrl+C`.

### Locally

Install the `uv` package manager (Python 3.13 is fetched automatically).

```bash
docker compose up broker  # from the repository root
uv run stream.py          # from this folder
```
The first command starts Kafka on `localhost:9092`; run the second command in another terminal.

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
