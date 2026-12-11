"""Train a ML model to predict error in the feed's arrival ETA."""

import argparse
import json
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from .model_training import train
from .training_data import read_input

import time

TRAIN_INTERVAL_SECONDS = 24 * 60 * 60

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        required=True,
        help="Training file/table path, or Delta data root for ctp-delta",
    )
    parser.add_argument("--format", choices=("csv", "delta", "ctp-delta"), default="csv") # ctp-delta is the args we will use for our project, csv and the other is for testing purposes 
    parser.add_argument("--output", required=True, help="Directory for the model")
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

    while True:
        spark = create_spark()

        try:
            source = read_input(spark,args.input,args.format,)
            summary = train(source, Path(args.output))
            print(json.dumps(summary, indent=2))
        except Exception as exc:
            print(f"Ml training failed: {exc}", flush=True)
        finally:
            spark.stop()
        print("Waiting for next training...",flush=True)
        time.sleep(TRAIN_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
