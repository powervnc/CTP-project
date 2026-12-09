"""Read and prepare training data, split chronologically at the 80th-percentile cutoff."""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window, functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StructField,
    StructType,
)

REQUIRED_COLUMNS = (
    "snapshot_time_epoch",
    "route_id",
    "vehicle_id",
    "next_stop_id",
    "eta",
    "stops_left",
    "velocity",
    "actual_arrival_epoch",
)
FEATURE_COLUMNS = (
    "seconds_to_eta",
    "stops_left",
    "velocity",
)
LABEL_COLUMN = "eta_error_seconds"
TRIP_KEY = ("route_id", "vehicle_id", "trip_id", "start_date")
TRIP_UPDATE_COLUMNS = (
    *TRIP_KEY,
    "stop_sequence",
    "next_stop_id",
    "eta",
    "stops_left",
    "timestamp",
)
POSITION_COLUMNS = (
    *TRIP_KEY,
    "stop_sequence",
    "stop_id",
    "is_stopped",
    "velocity",
    "timestamp",
)
CSV_SCHEMA = StructType(
    [
        StructField("snapshot_time_epoch", LongType(), True),
        StructField("route_id", IntegerType(), True),
        StructField("vehicle_id", IntegerType(), True),
        StructField("next_stop_id", IntegerType(), True),
        StructField("eta", LongType(), True),
        StructField("stops_left", IntegerType(), True),
        StructField("velocity", DoubleType(), True),
        StructField("actual_arrival_epoch", LongType(), True),
    ]
)

MAX_ARRIVAL_WAIT_SECONDS = 900
MAX_POSITION_AGE_SECONDS = 120

def _require_columns(data: DataFrame, required: tuple[str, ...], source: str) -> None:
    """Raise a clear error if the input DataFrame lacks any required columns."""
    missing_columns = sorted(set(required) - set(data.columns))
    if missing_columns:
        raise ValueError(f"{source} is missing required columns: {missing_columns}")


def _build_ctp_training_rows(
    trip_updates: DataFrame, vehicle_positions: DataFrame, *, include_trip_key: bool = False
) -> DataFrame:
    """Join CTP trip updates to vehicle positions and their next-stop arrivals."""
    _require_columns(trip_updates, TRIP_UPDATE_COLUMNS, "Trip-update Delta table")
    _require_columns(vehicle_positions, POSITION_COLUMNS, "Vehicle-position Delta table")

    updates = trip_updates.select(
        *TRIP_UPDATE_COLUMNS, F.col("timestamp").cast(LongType()).alias("snapshot_time_epoch")
    ).dropDuplicates()
    
    snapshot_identity = (
        *TRIP_KEY,
        "stop_sequence",
        "next_stop_id",
        "eta",
        "stops_left",
        "snapshot_time_epoch",
    )
    
    vehicle_positions = (vehicle_positions.select(*POSITION_COLUMNS).dropDuplicates())
    position_events = vehicle_positions.select(
        *TRIP_KEY,
        F.col("timestamp").cast(LongType()).alias("position_timestamp"),
        F.col("velocity").cast(DoubleType()).alias("position_velocity"),
    ).filter(F.col("position_velocity").isNotNull())
    
    #Match each update to earlier positions for the same route and vehicle in order to find out the speed with which the vehicle come (we will keep only the positions with known speed).
    #Uses a simple inner join
    speed_matches = updates.join(position_events, list(TRIP_KEY)).filter(
    (F.col("snapshot_time_epoch") - F.col("position_timestamp")).between(0, MAX_POSITION_AGE_SECONDS)
    )
    
    # Partition by the snapshot identity -> get the most recent speed match
    nearest_speed_window = Window.partitionBy(*snapshot_identity).orderBy(
        F.col("position_timestamp").desc()
    )
    with_speed = (
        speed_matches.withColumn("_position_rank", F.row_number().over(nearest_speed_window))
        .filter(F.col("_position_rank") == 1)  # get the 1st match 
        .withColumnRenamed("position_velocity", "velocity")
    )

    #We want to identify when the vechile stopped (AFTER the trip update)
    stop_visit_key = [*TRIP_KEY, "stop_sequence", "next_stop_id"]
    stopped_positions = vehicle_positions.filter(F.col("is_stopped")).select(
        *TRIP_KEY,
        "stop_sequence",
        F.col("stop_id").alias("next_stop_id"),
        F.col("timestamp").cast(LongType()).alias("actual_arrival_epoch"),
    )
    arrival_matches = with_speed.join(stopped_positions, stop_visit_key).filter(
        (F.col("actual_arrival_epoch") - F.col("snapshot_time_epoch")).between(1, MAX_ARRIVAL_WAIT_SECONDS)
    )

    # If there are multiple matches, order them so the first is the earliest arrival.
    earliest_arrival_window = Window.partitionBy(*snapshot_identity).orderBy(
        F.col("actual_arrival_epoch")
    )
    output_columns = (*REQUIRED_COLUMNS, "trip_id", "start_date") if include_trip_key else REQUIRED_COLUMNS
    return (
        arrival_matches.withColumn("_arrival_rank", F.row_number().over(earliest_arrival_window))
        .filter(F.col("_arrival_rank") == 1)
        .select(*output_columns)
    )


def read_input(
    spark: SparkSession, input_path: str, input_format: str, *, include_trip_key: bool = False
) -> DataFrame:
    if input_format == "csv":
        return spark.read.option("header", True).schema(CSV_SCHEMA).csv(input_path)
    if input_format == "delta":
        return spark.read.format("delta").load(input_path)
    if input_format != "ctp-delta":
        raise ValueError(f"Unsupported input format: {input_format}")

    data_path = Path(input_path)
    trip_updates = spark.read.format("delta").load(str(data_path / "trip_update"))
    vehicle_positions = spark.read.format("delta").load(str(data_path / "position"))
    return _build_ctp_training_rows(trip_updates, vehicle_positions, include_trip_key=include_trip_key)


def prepare_training_rows(source: DataFrame) -> tuple[DataFrame, int]:
    """Drop incomplete rows and derive ETA seconds and ETA-error labels."""
    _require_columns(source, REQUIRED_COLUMNS, "Training input")

    usable_condition = F.lit(True)
    for column in REQUIRED_COLUMNS:
        usable_condition = usable_condition & F.col(column).isNotNull()

    counts = source.agg(
        F.count(F.lit(1)).alias("row_count"),
        F.count(F.when(usable_condition, F.lit(1))).alias("usable_count"),
    ).first()
    dropped_rows = counts["row_count"] - counts["usable_count"]
    if dropped_rows:
        print(f"Excluded {dropped_rows} rows with missing required values.")

    usable = source.filter(usable_condition)
    prepared = (
        usable.withColumn(
            "seconds_to_eta", F.col("eta") - F.col("snapshot_time_epoch")
        )
        .withColumn(
            LABEL_COLUMN,
            F.col("actual_arrival_epoch") - F.col("eta"),
        )
    )
    return prepared, dropped_rows


def _chronological_split_with_counts(
    data: DataFrame,
) -> tuple[DataFrame, DataFrame, int, int]:
    """Split rows at the 80th-percentile timestamp"""
    cutoffs = data.approxQuantile("snapshot_time_epoch", [0.8], 0.0)
    if not cutoffs:
        raise ValueError("Cannot split training data: no prediction timestamps were found.")

    cutoff = cutoffs[0]
    train = data.filter(F.col("snapshot_time_epoch") <= cutoff)
    test = data.filter(F.col("snapshot_time_epoch") > cutoff)
    train_count, test_count = train.count(), test.count()
    if train_count < 2 or test_count < 1:
        raise ValueError(
            "Need at least two training rows and one later test row. "
            "Add more distinct snapshot times."
        )
    return train, test, train_count, test_count


def chronological_split(data: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return chronological training and test DataFrames"""
    train, test, _, _ = _chronological_split_with_counts(data)
    return train, test
