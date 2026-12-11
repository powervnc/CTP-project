# Batch processing layer

Trains a ML model (Random Forest) to estimate the error in the CTP GTFS-Realtime feed's arrival ETA (expected arrival time).

For each trip update, the model predicts the difference between the observed arrival at the next stop and the ETA provided by the feed:

```text
ETA error = actual arrival - feed ETA
```

A positive error means the vehicle arrived later than predicted and a negative error means it arrived earlier. The predicted error can be added to the feed ETA to obtain a corrected estimate (actual arrival = feed ETA + ETA error).


## Model inputs

| Feature | Description |
|---|---|
| `seconds_to_eta` | Difference between the feed ETA and the trip-update snapshot time, in seconds |
| `velocity` | Vehicle speed at its latest matching position before or at the snapshot, in m/s |
| `stops_left` | Number of remaining stops |
| `low_speed` | Binary indicator of whether the velocity is at most 3 m/s |
| `zero_speed` | Binary indicator of whether the velocity is zero |
| `eta_speed` | Product of `seconds_to_eta` and `velocity` |
| `seconds_per_stop` | Ratio between `seconds_to_eta` and `stops_left`, with a minimum denominator of 1 |
| `period_night` | Binary indicator for the night period (00:00–06:00) |
| `period_morning` | Binary indicator for the morning period (06:00–12:00) |
| `period_afternoon` | Binary indicator for the afternoon period (12:00–18:00) |
| `period_evening` | Binary indicator for the evening period (18:00–24:00) |
| `hour_sin` | Sine component of the cyclic hour encoding |
| `hour_cos` | Cosine component of the cyclic hour encoding |
| `weekday_sin` | Sine component of the cyclic weekday encoding |
| `weekday_cos` | Cosine component of the cyclic weekday encoding |
| `route_id` |  |
| `next_stop_id` | |

Calendar features are calculated using the `Bucharest` time zone.

### Train/test split

The data is split chronologically using `snapshot_time_epoch`. Updates at or
before the 80th-percentile time cutoff are used for training and the others are
used for testing.

## How to run

### With Docker

Start the services that collect and store live CTP data:

```powershell
docker compose up --build -d broker ingestion batch-storage
```

Ingestion publishes feed updates to Kafka, batch storage writes them to the
Delta tables under `data` (wait for a while in order to collect data for training).

Train from the collected CTP data:

```powershell
docker compose exec batch-storage uv run --no-sync python -m batch_processing.train_arrival_delay `
  --input data `
  --format ctp-delta `
  --output data/models/arrival-eta-error-current
```

Export the prepared training rows as a CSV. Spark writes the CSV into an output
directory ( use a different directory for each version to preserve older exports) :

```powershell
docker compose exec batch-storage uv run --no-sync python -m batch_processing.analysis `
  --output data/eda_export_v3
```

For a quick test, train from the
sample CSV:

```powershell
docker compose exec batch-storage uv run --no-sync python -m batch_processing.train_arrival_delay `
  --input batch_processing/sample_training_data.csv `
  --format csv `
  --output data/models/arrival-eta-error-current
```

Use `--input` for the source path and `--output` for the model directory.

| Format | Input |
|---|---|
| `csv` (default) | CSV file containing the training columns |
| `delta` | Delta table containing the training columns |
| `ctp-delta` | Data directory containing `trip_update/` and `position/` Delta tables |

## Fetch the latest model

Start the internal HTTP service with `docker compose up -d --build model-server`. Use `GET http://model-server:8080/model` returns the latest model's coefficients, intercept, and training timestamp.


## Code layout

| File | Role |
|---|---|
| `train_arrival_delay.py` | Command-line entry point and Spark configuration |
| `training_data.py` | Reads data and constructs training rows |
| `model_training.py` | Trains, evaluates, and saves model |
| `test_train_arrival_delay.py` | Tests for training and data preparation (to be improved)|
| `sample_training_data.csv` | Example input data| 
| `model_features.py` | Code for obtaining features |
| `model_server.py` | HTTP server that provides the ML model |
| `analysis.py` | Prepares and exports training data (used for data analysis) |
| `test_model_features.py` | Tests for model feature engineering |