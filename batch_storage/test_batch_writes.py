import unittest
from types import SimpleNamespace
from unittest.mock import Mock, sentinel

from fill_data import write_trip_updates, write_vehicle_positions


class BatchWriteTests(unittest.TestCase):
    def assert_batch_write(self, writer, message, expected_rows, extra_message=None):
        """Verify that unread Kafka messages are written in a single batch."""
        messages = [
            SimpleNamespace(value={**message, "ts": timestamp})
            for timestamp in (100, 101, 102)
        ]
        messages.insert(1, SimpleNamespace(value={**message, "trip_id": "", "ts": 100}))
        messages.insert(2, SimpleNamespace(value={**message, "vehicle_id": "invalid", "ts": 100}))
        if extra_message is not None:
            messages.append(SimpleNamespace(value=extra_message))
        consumer = Mock()
        # The mock raises StopIteration after returning both poll results.
        consumer.poll.side_effect = [{}, {0: messages}]

        spark = Mock()
        dataframe = spark.createDataFrame.return_value
        dataframe_writer = dataframe.coalesce.return_value.write
        delta_writer = dataframe_writer.format.return_value
        schema_writer = delta_writer.option.return_value
        append_writer = schema_writer.mode.return_value
        table_path = "test-delta-table"

        with self.assertRaises(StopIteration):
            writer(spark, consumer, sentinel.schema, table_path)

        spark.createDataFrame.assert_called_once_with(expected_rows, sentinel.schema) # verify that we have called all the functions only once
        dataframe.coalesce.assert_called_once_with(1)  # one file per batch
        dataframe_writer.format.assert_called_once_with("delta")
        delta_writer.option.assert_called_once_with("mergeSchema", "true")
        schema_writer.mode.assert_called_once_with("append")
        append_writer.save.assert_called_once_with(table_path)

    def test_trip_updates_write_one_batch(self):
        message = {
            "route_id": "1",
            "vehicle_id": "2",
            "trip_id": "run-1",
            "start_date": "20261204",
            "start_time": "08:15:00",
            "stops": [{"stop_id": "3", "stop_sequence": 0, "arrival_time": 200}],
        }
        expected_rows = [
            (1, 2, 3, 200, 1, timestamp, "run-1", "20261204", "08:15:00", 0)
            for timestamp in (100, 101, 102)
        ]
        update_without_eta = {
            **message,
            "ts": 103,
            "stops": [{**message["stops"][0], "arrival_time": None}],
        }
        self.assert_batch_write(
            write_trip_updates, message, expected_rows, extra_message=update_without_eta
        )

    def test_vehicle_positions_write_one_batch(self):
        message = {
            "route_id": "1",
            "vehicle_id": "2",
            "trip_id": "run-1",
            "start_date": "20261204",
            "start_time": "08:15:00",
            "stop_id": "3",
            "stop_sequence": 0,
            "status": "STOPPED_AT",
            "lat": 46.5,
            "lon": 23.5,
            "bearing": 90,
            "speed_ms": 4.5,
        }
        expected_rows = [
            (1, 2, 3, True, 46.5, 23.5, 90.0, 4, timestamp, "run-1", "20261204", "08:15:00", 0)
            for timestamp in (100, 101, 102)
        ]
        self.assert_batch_write(write_vehicle_positions, message, expected_rows)
