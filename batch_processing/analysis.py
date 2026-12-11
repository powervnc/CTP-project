import argparse

from .train_arrival_delay import create_spark
from .training_data import (
    read_input,
    prepare_training_rows,
    LABEL_COLUMN,
)

from .model_features import MODEL_INPUT_COLUMNS


def main():
    parser = argparse.ArgumentParser(description="Export prepared training rows as CSV.")
    parser.add_argument(
        "--output",
        default="data/eda_export",
        help="Output directory for Spark's CSV export (default: data/eda_export).",
    )
    args = parser.parse_args()

    spark = create_spark()

    try:
        source = read_input(
            spark,
            "data",
            "ctp-delta",
            include_trip_key=True,
        )

        prepared, dropped_rows = prepare_training_rows(source)

        prepared.show(20, truncate=False)
        prepared.printSchema()
        prepared.select(*MODEL_INPUT_COLUMNS,"seconds_to_eta",LABEL_COLUMN,).summary().show()
        prepared.coalesce(1).write.mode("overwrite").option("header", True).csv(args.output)

        total = prepared.count() + dropped_rows
        if (total > 0):
            print(f"The percentage of discarded data is {dropped_rows / total:.2%}!")
            

    finally:
        spark.stop()


if __name__ == "__main__":
    main()