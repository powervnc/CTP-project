import unittest
from types import SimpleNamespace
from unittest.mock import Mock, sentinel

from fill_data import write_trip_updates, write_vehicle_positions


class BatchWriteTests(unittest.TestCase):
    def assert_batch_write(self, writer, message, expected_rows):
        """Verify that unread Kafka messages are written in a single batch."""
        messages = [
            SimpleNamespace(value={**message, "ts": timestamp})
            for timestamp in (100, 101, 102)
        ]
        consumer = Mock()
        # The mock raises StopIteration after returning both poll results.
        consumer.poll.side_effect = [{}, {0: messages}]

        spark = Mock()
        dataframe_writer = spark.createDataFrame.return_value.write
        delta_writer = dataframe_writer.format.return_value
        append_writer = delta_writer.mode.return_value
        table_path = "test-delta-table"

        with self.assertRaises(StopIteration):
            writer(spark, consumer, sentinel.schema, table_path)

        spark.createDataFrame.assert_called_once_with(expected_rows, sentinel.schema) # verify that we have called all the functions only once
        dataframe_writer.format.assert_called_once_with("delta")
        delta_writer.mode.assert_called_once_with("append")
        append_writer.save.assert_called_once_with(table_path)

    def test_trip_updates_write_one_batch(self):
        message = {
            "route_id": "1",
            "vehicle_id": "2",
            "stops": [{"stop_id": "3", "arrival_time": 200}],
        }
        expected_rows = [(1, 2, 3, 200, 1, timestamp) for timestamp in (100, 101, 102)]
        self.assert_batch_write(write_trip_updates, message, expected_rows)

    def test_vehicle_positions_write_one_batch(self):
        message = {
            "route_id": "1",
            "vehicle_id": "2",
            "stop_id": "3",
            "status": "STOPPED_AT",
            "lat": 46.5,
            "lon": 23.5,
            "bearing": 90,
            "speed_ms": 4.5,
        }
        expected_rows = [
            (1, 2, 3, True, 46.5, 23.5, 90.0, 4, timestamp)
            for timestamp in (100, 101, 102)
        ]
        self.assert_batch_write(write_vehicle_positions, message, expected_rows)
