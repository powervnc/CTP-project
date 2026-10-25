import unittest

from kafka_sink import KafkaSink


class FakeProducer:
    def __init__(self) -> None:
        self.messages: list[tuple[str, str, dict[str, object]]] = []

    def send(self, topic: str, key: str, value: dict[str, object]) -> None:
        self.messages.append((topic, key, value))


class KafkaSinkDeduplicationTests(unittest.TestCase):
    """Check duplicate Kafka records are skipped"""

    def setUp(self) -> None:
        self.sink = KafkaSink.__new__(KafkaSink)
        self.sink.producer = FakeProducer()
        self.sink.last_sent = {}

    def test_skips_duplicate_when_only_timestamps_change(self) -> None:
        first_record = {
            "vehicle_id": "bus-1",
            "lat": 46.75,
            "feed_ts": 100,
            "ingested_at": 101,
        }
        duplicate_record = {
            "vehicle_id": "bus-1",
            "lat": 46.75,
            "feed_ts": 110,
            "ingested_at": 111,
        }

        self.sink.send("vehicle_positions", "bus-1", first_record)
        self.sink.send("vehicle_positions", "bus-1", duplicate_record)

        self.assertEqual(len(self.sink.producer.messages), 1)

    def test_sends_record_again_when_data_changes(self) -> None:
        self.sink.send(
            "vehicle_positions",
            "bus-1",
            {"vehicle_id": "bus-1", "lat": 46.75},
        )
        self.sink.send(
            "vehicle_positions",
            "bus-1",
            {"vehicle_id": "bus-1", "lat": 46.76},
        )

        self.assertEqual(len(self.sink.producer.messages), 2)


if __name__ == "__main__":
    unittest.main()
