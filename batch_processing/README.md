# Batch processing layer

Trains a Spark ML model to estimate the error in the CTP GTFS-Realtime feed's arrival ETA (expected arrival time).

For each trip update, the model predicts the difference between the observed arrival at the next stop and the ETA provided by the feed:

```text
ETA error = actual arrival - feed ETA
```

A positive error means the vehicle arrived later than predicted and a negative error means it arrived earlier. The predicted error can be added to the feed ETA to obtain a corrected estimate (actual arrival = feed ETA + ETA error).

## Model inputs

| Feature | Description |
|---|---|
| `seconds_to_eta` | The difference between the trip-update snapshot time and the feed ETA |
| `stops_left` | Nr. of stops remaining |
| `velocity` | Velocity of the vehicle at its latest position before the snapshot |

> **Note:** See [`sample_training_data.csv`](./sample_training_data.csv) for an example of the model features used for training.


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
  --output data/models/arrival-eta-error-v1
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
  --output data/models/arrival-eta-error-sample-v1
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

