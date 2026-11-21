# Batch processing prototype

This folder is the offline training part of the ML layer. It reads a prepared
trip-stop training dataset, trains a delay model with Spark MLlib, evaluates it
against the current feed-reported delay, and saves the model and metrics.

It does not consume Kafka directly or run live predictions. The sample CSV is
synthetic and exists only to demonstrate the expected input shape and training
flow.

## Input contract

The CSV or Delta table must contain one row per trip-stop prediction snapshot:

| Column | Meaning |
|---|---|
| `snapshot_time_epoch` | Unix time when the prediction snapshot was available |
| `route_id` | Route identifier |
| `stop_id` | Stop being predicted |
| `stop_sequence` | Stop's sequence in the trip |
| `scheduled_arrival_epoch` | Scheduled arrival time at that stop |
| `feed_delay_seconds` | Delay reported by the live feed at snapshot time |
| `speed_ms` | Vehicle speed at snapshot time |
| `actual_arrival_epoch` | Observed arrival time; training label only |

The job derives `seconds_to_scheduled` and `actual_delay_seconds`. It must not
use `actual_arrival_epoch` as a model feature: that value is only known after the
bus arrives.

The realtime processor's feed-derived delay is a feature and a simple baseline,
not the actual-arrival label. Historical vehicle-position data will be needed to
derive `actual_arrival_epoch`.

## Run with the sample

From the repository root, in an environment with the project's Spark/Delta
dependencies and a Spark-compatible Java runtime:

```powershell
uv run --project batch_storage python batch_processing/train_arrival_delay.py `
  --input batch_processing/sample_training_data.csv `
  --format csv `
  --output batch_processing/runs/arrival-delay-v1
```

For a prepared Delta table, use `--format delta` and pass its table path as
`--input`. The output directory contains a Spark ML pipeline model and
`metrics.json`. Choose a new output directory for each run.

## Next integration steps

1. Persist the Kafka history in Delta and prepare rows using the input contract
   above.
2. Derive actual arrival times from observed vehicle positions and validate
   those labels.
3. Add features only when they are available both in historical training data
   and to the realtime processor at prediction time.
4. Make the saved model directory available to the realtime service; that
   service owns live inference and writing predictions to speed storage.
