"""Test batch-data preparation and arrival-ETA model training."""

import json
import math
import tempfile
import unittest
from pathlib import Path

import joblib
import pandas as pd
from batch_processing.model_features import build_model_features
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BooleanType,
    ByteType,
    DoubleType,
    LongType,
    ShortType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from batch_processing.model_training import train
from batch_processing.training_data import (
    _build_ctp_training_rows,
    prepare_training_rows,
    read_input,
)


TRIP_UPDATE_SCHEMA = StructType(
    [
        StructField("route_id", ShortType(), False),
        StructField("vehicle_id", ShortType(), False),
        StructField("next_stop_id", ShortType(), False),
        StructField("eta", LongType(), False),
        StructField("stops_left", ByteType(), False),
        StructField("timestamp", LongType(), False),
        StructField("trip_id", StringType(), False),
        StructField("start_date", StringType(), False),
        StructField("start_time", StringType(), False),
        StructField("stop_sequence", IntegerType(), False),
    ]
)
VEHICLE_POSITION_SCHEMA = StructType(
    [
        StructField("route_id", ShortType(), False),
        StructField("vehicle_id", ShortType(), False),
        StructField("stop_id", ShortType(), False),
        StructField("is_stopped", BooleanType(), False),
        StructField("latitude", DoubleType(), False),
        StructField("longitude", DoubleType(), False),
        StructField("bearing", DoubleType(), False),
        StructField("velocity", ShortType(), False),
        StructField("timestamp", LongType(), False),
        StructField("trip_id", StringType(), False),
        StructField("start_date", StringType(), False),
        StructField("start_time", StringType(), False),
        StructField("stop_sequence", IntegerType(), False),
    ]
)


class CtpBatchTrainingRowsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("arrival-eta-error-adapter-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_builds_eta_error_rows_from_batch_tables(self) -> None:
        trip_updates = self.spark.createDataFrame(
            [
                (20, 101, 70, 150, 3, 100, "trip-a", "20261204", "08:00:00", 7),
                (20, 101, 70, 155, 2, 110, "trip-a", "20261204", "08:00:00", 7),
                (20, 101, 70, 165, 2, 120, "trip-a", "20261204", "08:00:00", 7),
                (20, 101, 70, 170, 1, 130, "trip-a", "20261204", "08:00:00", 7),
                (20, 101, 70, 180, 1, 165, "trip-a", "20261204", "08:00:00", 7),
                (20, 101, 72, 190, 1, 175, "trip-a", "20261204", "08:00:00", 8),
            ],
            TRIP_UPDATE_SCHEMA,
        )
        vehicle_positions = self.spark.createDataFrame(
            [
                (20, 101, 69, False, 46.0, 23.0, 90.0, 5, 90, "trip-a", "20261204", "08:00:00", 6),
                (20, 101, 69, False, 46.0, 23.0, 90.0, 4, 100, "trip-a", "20261204", "08:00:00", 6),
                (20, 101, 69, False, 46.0, 23.0, 90.0, 3, 110, "trip-a", "20261204", "08:00:00", 6),
                (20, 101, 69, False, 46.0, 23.0, 90.0, 2, 120, "trip-a", "20261204", "08:00:00", 6),
                (20, 101, 69, False, 46.0, 23.0, 90.0, 1, 130, "trip-a", "20261204", "08:00:00", 6),
                (20, 101, 70, True, 46.0, 23.0, 0.0, 0, 135, "trip-a", "20261204", "08:00:00", 9),
                (20, 101, 70, True, 46.0, 23.0, 0.0, 0, 140, "trip-b", "20261204", "08:00:00", 7),
                (20, 101, 70, False, 46.0, 23.0, 90.0, 3, 150, "trip-a", "20261204", "08:00:00", 7),
                (20, 101, 70, True, 46.0, 23.0, 0.0, 0, 160, "trip-a", "20261204", "08:00:00", 7),
                (20, 101, 70, True, 46.0, 23.0, 0.0, 0, 170, "trip-a", "20261204", "08:00:00", 7),
                (20, 101, 72, False, 46.0, 23.0, 90.0, 3, 180, "trip-a", "20261204", "08:00:00", 8),
            ],
            VEHICLE_POSITION_SCHEMA,
        )

        source = _build_ctp_training_rows(
            trip_updates, vehicle_positions, include_trip_key=True
        )
        prepared, dropped_rows = prepare_training_rows(source)
        rows = prepared.orderBy("snapshot_time_epoch").collect()

        self.assertEqual(dropped_rows, 0)
        self.assertEqual(len(rows), 5)
        self.assertEqual({row.trip_id for row in rows}, {"trip-a"})
        self.assertEqual({row.start_date for row in rows}, {"20261204"})
        self.assertEqual(
            [
                (
                    row.snapshot_time_epoch,
                    row.seconds_to_eta,
                    row.velocity,
                    row.actual_arrival_epoch,
                    row.eta_error_seconds,
                )
                for row in rows
            ],
            [
                (100, 50, 4.0, 160, 10),
                (110, 45, 3.0, 160, 5),
                (120, 45, 2.0, 160, -5),
                (130, 40, 1.0, 160, -10),
                (165, 15, 0.0, 170, -10),
            ],
        )

    def test_batch_rows_train_and_persist_eta_error_model(self) -> None:
        timestamps = list(range(100, 200, 10))
        eta_offsets = (90, 110, 100, 130, 80, 140, 120, 95, 160, 105)
        stops_left = (5, 4, 4, 3, 2, 3, 1, 5, 2, 1)
        velocities = (5, 4, 7, 3, 8, 2, 6, 9, 1, 5)
        trip_updates = self.spark.createDataFrame(
            [
                (20, 101, 70, timestamp + eta_offsets[index], stops_left[index], timestamp,
                 "trip-a", "20261204", "08:00:00", 7)
                for index, timestamp in enumerate(timestamps)
            ],
            TRIP_UPDATE_SCHEMA,
        )
        position_rows = [
            (
                20,
                101,
                69,
                False,
                46.0,
                23.0,
                90.0,
                velocities[index],
                timestamp,
                "trip-a",
                "20261204",
                "08:00:00",
                6,
            )
            for index, timestamp in enumerate(timestamps)
        ]
        position_rows.append(
            (20, 101, 70, True, 46.0, 23.0, 0.0, 0, 500, "trip-a", "20261204", "08:00:00", 7)
        )
        vehicle_positions = self.spark.createDataFrame(
            position_rows, VEHICLE_POSITION_SCHEMA
        )
        source = _build_ctp_training_rows(trip_updates, vehicle_positions)

        with tempfile.TemporaryDirectory() as temporary_directory:
            output_path = Path(temporary_directory) / "batch-eta-model"
            summary = train(source, output_path)

            self.assertEqual(summary["label"], "eta_error_seconds")
            training_rows = summary["training_rows"]
            test_rows = summary["test_rows"]
            self.assertIsInstance(training_rows, int)
            self.assertIsInstance(test_rows, int)
            assert isinstance(training_rows, int)
            assert isinstance(test_rows, int)
            self.assertEqual(training_rows + test_rows, 10)
            self.assertEqual(summary["dropped_rows"], 0)
            self.assertTrue((output_path / "model.joblib").is_file())
            self.assertTrue((output_path / "metrics.json").is_file())


class TrainingFlowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("arrival-eta-error-training-flow-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_sample_csv_trains_and_saves_model_and_metrics(self) -> None:
        sample_path = Path(__file__).with_name("sample_training_data.csv")
        with tempfile.TemporaryDirectory() as temporary_directory:
            output_path = Path(temporary_directory) / "arrival-eta-error-model"
            source = read_input(self.spark, str(sample_path), "csv")
            summary = train(source, output_path)

            training_rows = summary["training_rows"]
            test_rows = summary["test_rows"]
            dropped_rows = summary["dropped_rows"]
            self.assertIsInstance(training_rows, int)
            self.assertIsInstance(test_rows, int)
            self.assertIsInstance(dropped_rows, int)
            assert isinstance(training_rows, int)
            assert isinstance(test_rows, int)
            assert isinstance(dropped_rows, int)
            self.assertEqual(training_rows + test_rows, 12)
            self.assertEqual(dropped_rows, 0)
            self.assertGreaterEqual(training_rows, 2)
            self.assertGreaterEqual(test_rows, 1)
            self.assertTrue((output_path / "model.joblib").is_file())
            with (output_path / "metrics.json").open(encoding="utf-8") as file:
                saved_summary = json.load(file)
            self.assertEqual(saved_summary, summary)

            metrics = summary["metrics"]
            self.assertIsInstance(metrics, dict)
            assert isinstance(metrics, dict)
            self.assertEqual(
                set(metrics),
                {
                    "model_mae_seconds",
                    "model_rmse_seconds",
                    "eta_baseline_mae_seconds",
                },
            )
            for value in metrics.values():
                self.assertIsInstance(value, (int, float))
                self.assertTrue(math.isfinite(value))

            saved_model = joblib.load(output_path/"model.joblib")
            live_inputs = pd.DataFrame({
                "snapshot_time_epoch": [1700000000],
                "route_id": [20],
                "next_stop_id": [70],
                "eta": [1700000420],
                "stops_left": [4],
                "velocity": [8.0],
            })
            live_features = build_model_features(live_inputs)
            prediction = float(saved_model.predict(live_features)[0])
            self.assertIsInstance(prediction, (int, float))
            self.assertTrue(math.isfinite(prediction))


if __name__ == "__main__":
    unittest.main()
