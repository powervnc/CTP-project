"""Train an offline Spark ML model for arrival delay from prepared trip-stop rows."""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

REQUIRED_COLUMNS = (
    "snapshot_time_epoch",
    "route_id",
    "stop_id",
    "stop_sequence",
    "scheduled_arrival_epoch",
    "feed_delay_seconds",
    "speed_ms",
    "actual_arrival_epoch",
)
FEATURE_COLUMNS = (
    "seconds_to_scheduled",
    "feed_delay_seconds",
    "speed_ms",
    "stop_sequence",
)
LABEL_COLUMN = "actual_delay_seconds"

CSV_SCHEMA = StructType(
    [
        StructField("snapshot_time_epoch", LongType(), True),
        StructField("route_id", StringType(), True),
        StructField("stop_id", StringType(), True),
        StructField("stop_sequence", IntegerType(), True),
        StructField("scheduled_arrival_epoch", LongType(), True),
        StructField("feed_delay_seconds", DoubleType(), True),
        StructField("speed_ms", DoubleType(), True),
        StructField("actual_arrival_epoch", LongType(), True),
    ]
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="CSV file or Delta table path")
    parser.add_argument("--format", choices=("csv", "delta"), default="csv")
    parser.add_argument("--output", required=True, help="New directory for this model run")
    return parser.parse_args()


def create_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName("ctp-arrival-delay-training")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def read_input(spark: SparkSession, input_path: str, input_format: str) -> DataFrame:
    if input_format == "csv":
        return (
            spark.read.option("header", True)
            .schema(CSV_SCHEMA)
            .csv(input_path)
        )
    return spark.read.format("delta").load(input_path)


def prepare_training_rows(source: DataFrame) -> tuple[DataFrame, int]:
    missing_columns = sorted(set(REQUIRED_COLUMNS) - set(source.columns))
    if missing_columns:
        raise ValueError(f"Training input is missing required columns: {missing_columns}")

    row_count = source.count()
    usable = source.filter(
        F.col("snapshot_time_epoch").isNotNull()
        & F.col("route_id").isNotNull()
        & F.col("stop_id").isNotNull()
        & F.col("stop_sequence").isNotNull()
        & F.col("scheduled_arrival_epoch").isNotNull()
        & F.col("feed_delay_seconds").isNotNull()
        & F.col("speed_ms").isNotNull()
        & F.col("actual_arrival_epoch").isNotNull()
    )
    dropped_rows = row_count - usable.count()
    if dropped_rows:
        print(f"Excluded {dropped_rows} rows with missing required values.")

    prepared = (
        usable.withColumn(
            "seconds_to_scheduled",
            F.col("scheduled_arrival_epoch") - F.col("snapshot_time_epoch"),
        )
        .withColumn(
            LABEL_COLUMN,
            F.col("actual_arrival_epoch") - F.col("scheduled_arrival_epoch"),
        )
    )
    return prepared, dropped_rows


def chronological_split(data: DataFrame) -> tuple[DataFrame, DataFrame]:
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
    return train, test


def evaluate(model, test: DataFrame) -> dict[str, float]:
    predictions = model.transform(test)
    metrics = predictions.agg(
        F.avg(F.abs(F.col(LABEL_COLUMN) - F.col("prediction"))).alias("model_mae_seconds"),
        F.sqrt(
            F.avg(F.pow(F.col(LABEL_COLUMN) - F.col("prediction"), 2))
        ).alias("model_rmse_seconds"),
        F.avg(
            F.abs(F.col(LABEL_COLUMN) - F.col("feed_delay_seconds"))
        ).alias("feed_baseline_mae_seconds"),
    ).first()
    return {key: float(metrics[key]) for key in metrics.asDict()}


def train(source: DataFrame, output_path: Path) -> dict[str, object]:
    if output_path.exists():
        raise FileExistsError(f"Output directory already exists: {output_path}")

    prepared, dropped_rows = prepare_training_rows(source)
    train_rows, test_rows = chronological_split(prepared)

    pipeline = Pipeline(
        stages=[
            VectorAssembler(
                inputCols=list(FEATURE_COLUMNS),
                outputCol="features",
                handleInvalid="error",
            ),
            LinearRegression(
                featuresCol="features",
                labelCol=LABEL_COLUMN,
                predictionCol="prediction",
            ),
        ]
    )
    model = pipeline.fit(train_rows)
    metrics = evaluate(model, test_rows)

    output_path.mkdir(parents=True)
    model.write().save(str(output_path / "model"))
    summary: dict[str, object] = {
        "model_type": "pyspark.ml.regression.LinearRegression",
        "features": list(FEATURE_COLUMNS),
        "label": LABEL_COLUMN,
        "split": "chronological 80/20 by snapshot_time_epoch",
        "training_rows": train_rows.count(),
        "test_rows": test_rows.count(),
        "dropped_rows": dropped_rows,
        "metrics": metrics,
        "trained_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    with (output_path / "metrics.json").open("w", encoding="utf-8") as file:
        json.dump(summary, file, indent=2)
        file.write("\n")
    return summary


def main() -> None:
    args = parse_args()
    spark = create_spark()
    try:
        source = read_input(spark, args.input, args.format)
        summary = train(source, Path(args.output))
        print(json.dumps(summary, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
