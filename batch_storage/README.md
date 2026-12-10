# Batch storage layer

Stores the fetched public transport data in Delta Lake with Spark.
It stores data that is no longer cached in the ingestion/speed processing layers.

## How to run

### With Docker

```bash
docker build -t batch-storage .
docker run --rm batch-storage
```

Stop with `Ctrl+C`.

### Locally

Install the `uv` package manager (Python 3.13 is fetched automatically).

```bash
uv run fill_data.py
```

## Code layout

| File                              | Role                                                                 |
|-----------------------------------|----------------------------------------------------------------------|
| `fill_data.py` (will be replaced) | Fills the datalake with the data originating from the Kafka topics trip_updates and vehicle_positions. |

## Dependencies

Python 3.13 and all package versions are pinned (`pyproject.toml`, `uv.lock`). After changing dependencies,
run `uv lock` and commit `uv.lock`, because the Docker build installs from it with `--frozen`.

The version 3 exploratory notebook uses the optional UMAP dependency. To prepare
the local notebook environment, run `uv sync --extra analysis` from this folder.
