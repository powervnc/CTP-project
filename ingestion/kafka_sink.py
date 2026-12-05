"""Kafka producer sink for ingestion records."""
import os

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient
from kafka.serializer import DefaultSerializer, JsonSerializer

from config import FEEDS
from parsers import Record


class KafkaSink:
    """Ensures ingestion topics exist and sends keyed JSON records to Kafka."""

    def __init__(self) -> None:
        bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092") #in the absence of env variable, use localhost
        admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers) #temporary client used only for reading the existing topics
        try:
            existing_topics = set(admin.list_topics())
            new_topics = { 
                topic: {"num_partitions": 1, "replication_factor": 1}
                for topic in set(FEEDS.values()) - existing_topics # detect which topics which have not yet been created
            }
            if new_topics:
                admin.create_topics(new_topics, wait_for_metadata=True)
        finally:
            admin.close()

        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            key_serializer=DefaultSerializer(encoding="utf-8"),
            value_serializer=JsonSerializer(encoding="utf-8"),
        )
        self.last_sent: dict[tuple[str, str], Record] = {}

    def send(self, topic: str, key: str, record: Record) -> None:
        identity = (topic, key)
        content = {
            field: value
            for field, value in record.items()
            if field not in {"feed_ts", "ingested_at"}
        }
        if key and self.last_sent.get(identity) == content:
            return
        self.producer.send(topic, key=key, value=record)
        if key:
            self.last_sent[identity] = content

    def flush(self) -> None:
        self.producer.flush()
        
    def close(self) -> None:
        self.producer.close()
