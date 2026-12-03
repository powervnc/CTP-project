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
TRIP_UPDATE_COLUMNS = (
    "route_id",
    "vehicle_id",
    "next_stop_id",
    "eta",
    "stops_left",
    "timestamp",
)
POSITION_COLUMNS = (
    "route_id",
    "vehicle_id",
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


def _require_columns(data: DataFrame, required: tuple[str, ...], source: str) -> None:
    """Raise a clear error if the input DataFrame lacks any required columns."""
    missing_columns = sorted(set(required) - set(data.columns))
    if missing_columns:
        raise ValueError(f"{source} is missing required columns: {missing_columns}")


def _build_ctp_training_rows(
    trip_updates: DataFrame, vehicle_positions: DataFrame
) -> DataFrame:
    """Join CTP trip updates to vehicle positions and their next-stop arrivals."""
    _require_columns(trip_updates, TRIP_UPDATE_COLUMNS, "Trip-update Delta table")
    _require_columns(vehicle_positions, POSITION_COLUMNS, "Vehicle-position Delta table")

    updates = trip_updates.withColumn(
        "snapshot_time_epoch", F.col("timestamp").cast(LongType())
    ).select(*TRIP_UPDATE_COLUMNS, "snapshot_time_epoch")
    
    snapshot_identity = (
        "route_id",
        "vehicle_id",
        "next_stop_id",
        "eta",
        "stops_left",
        "snapshot_time_epoch",
    )

    position_events = vehicle_positions.select( # just gave aliases
        "route_id",
        "vehicle_id",
        F.col("timestamp").cast(LongType()).alias("position_timestamp"),
        F.col("velocity").cast(DoubleType()).alias("position_velocity"),
    )
    
    #Match each update to earlier positions for the same route and vehicle in order to find out the speed with which the vehicle come (we will keep only the positions with known speed).
    #Uses a simple inner join
    speed_matches = updates.alias("u").join( 
        position_events.alias("p"),
        (
            (F.col("u.route_id") == F.col("p.route_id"))
            & (F.col("u.vehicle_id") == F.col("p.vehicle_id"))
            & (F.col("p.position_timestamp") <= F.col("u.snapshot_time_epoch"))
            & F.col("p.position_velocity").isNotNull()
        ),
        how="inner",
    )
    
    #Remember, we want to obtained the most recent match. 
    #We will partition the speed matches using the columns established in snapshot_identity: the route, the vehicle etc. 
    nearest_speed_window = Window.partitionBy(
        *[F.col(f"u.{column}") for column in snapshot_identity]
    ).orderBy(F.col("p.position_timestamp").desc())
    
    with_speed = (
        speed_matches.withColumn(
            "_position_rank", F.row_number().over(nearest_speed_window)
        )
        .filter(F.col("_position_rank") == 1) # get the first match (most recent)
        .select(
            *[F.col(f"u.{column}").alias(column) for column in updates.columns],
            F.col("p.position_velocity").alias("velocity"),
        )
    )

    #We want to identify when the vechile stopped (AFTER the trip update)
    stopped_positions = vehicle_positions.filter(F.col("is_stopped")).select(
        "route_id",
        "vehicle_id",
        "stop_id",
        F.col("timestamp").cast(LongType()).alias("actual_arrival_epoch"),
    )
    arrival_matches = with_speed.alias("u").join(
        stopped_positions.alias("p"),
        (
            (F.col("u.route_id") == F.col("p.route_id"))
            & (F.col("u.vehicle_id") == F.col("p.vehicle_id"))
            & (F.col("u.next_stop_id") == F.col("p.stop_id"))
            & (F.col("p.actual_arrival_epoch") > F.col("u.snapshot_time_epoch"))
        ),
        how="inner",
    )
    #If there are multiple matches, order them so the first is the earliest arrival.
    earliest_arrival_window = Window.partitionBy(
        *[F.col(f"u.{column}") for column in snapshot_identity]
    ).orderBy(F.col("p.actual_arrival_epoch"))
    output_columns = (
        "snapshot_time_epoch",
        "route_id",
        "vehicle_id",
        "next_stop_id",
        "eta",
        "stops_left",
        "velocity",
    )
    return (
        arrival_matches.withColumn(
            "_arrival_rank", F.row_number().over(earliest_arrival_window)
        )
        .filter(F.col("_arrival_rank") == 1)
        .select(
            *[F.col(f"u.{column}").alias(column) for column in output_columns],
            F.col("p.actual_arrival_epoch").alias("actual_arrival_epoch"),
        )
    )


def read_input(
    spark: SparkSession, input_path: str, input_format: str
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
    return _build_ctp_training_rows(trip_updates, vehicle_positions)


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
