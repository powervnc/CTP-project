"""Train a Spark ML model to predict error in the feed's arrival ETA."""

import argparse
import json
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

if __package__:
    from .model_training import evaluate, train
    from .training_data import (
        CSV_SCHEMA,
        FEATURE_COLUMNS,
        LABEL_COLUMN,
        POSITION_COLUMNS,
        REQUIRED_COLUMNS,
        TRIP_UPDATE_COLUMNS,
        _build_ctp_training_rows,
        _require_columns,
        chronological_split,
        prepare_training_rows,
        read_input,
    )
else:
    from model_training import evaluate, train
    from training_data import (
        CSV_SCHEMA,
        FEATURE_COLUMNS,
        LABEL_COLUMN,
        POSITION_COLUMNS,
        REQUIRED_COLUMNS,
        TRIP_UPDATE_COLUMNS,
        _build_ctp_training_rows,
        _require_columns,
        chronological_split,
        prepare_training_rows,
        read_input,
    )

__all__ = [
    "CSV_SCHEMA",
    "FEATURE_COLUMNS",
    "LABEL_COLUMN",
    "POSITION_COLUMNS",
    "REQUIRED_COLUMNS",
    "TRIP_UPDATE_COLUMNS",
    "_build_ctp_training_rows",
    "_require_columns",
    "chronological_split",
    "create_spark",
    "evaluate",
    "main",
    "parse_args",
    "prepare_training_rows",
    "read_input",
    "train",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        required=True,
        help="Training file/table path, or Delta data root for ctp-delta",
    )
    parser.add_argument("--format", choices=("csv", "delta", "ctp-delta"), default="csv")
    parser.add_argument("--output", required=True, help="New directory for this model run")
    args = parser.parse_args()
    return args


def create_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName("ctp-arrival-eta-error-training")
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


def main() -> None:
    args = parse_args()
    spark = create_spark()
    try:
        source = read_input(
            spark,
            args.input,
            args.format,
        )
        summary = train(source, Path(args.output))
        print(json.dumps(summary, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
