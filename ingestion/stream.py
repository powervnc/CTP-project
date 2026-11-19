"""Poll the Cluj GTFS-Realtime feeds and hand every entity to a sink as a plain, JSON-serialisable record.

Flow:  fetch(feed) -> PARSERS[feed](entity) -> Sink.send(topic, key, record)
"""
import time
from typing import Protocol

import requests
from google.transit import gtfs_realtime_pb2

from config import BASE, FEEDS, INTERVAL, KEY_FIELD, SINK_MODE
from parsers import PARSERS, Record
from console import PrintSink, load_static
from kafka_sink import KafkaSink

def fetch(name: str) -> gtfs_realtime_pb2.FeedMessage:
    msg = gtfs_realtime_pb2.FeedMessage()
    response = requests.get(BASE + name, timeout=15)
    response.raise_for_status()
    msg.ParseFromString(response.content)
    return msg


class Sink(Protocol):
    def send(self, topic: str, key: str, record: Record) -> None: ...

    def flush(self) -> None:
        """Called after the last record of each feed poll."""


def main(sink: Sink) -> None:
    next_poll = time.monotonic()
    try:
        while True:
            for feed, topic in FEEDS.items():
                try:
                    msg = fetch(feed)
                except Exception as ex:
                    print(f"[{feed}] error: {ex}")
                    continue
                ingested_at = round(time.time(), 3)  # when we received it, as opposed to when the feed says it was generated
                # The feed header timestamp is optional in GTFS-RT; without it, fall back to our own clock
                feed_ts = msg.header.timestamp if msg.header.HasField("timestamp") else int(ingested_at)
                print(f"\n=== {feed} @ {time.strftime('%H:%M:%S', time.gmtime(feed_ts))} UTC: {len(msg.entity)} entities")
                for e in msg.entity:
                    record = {**PARSERS[feed](e, feed_ts), "ingested_at": ingested_at}
                    sink.send(topic, record[KEY_FIELD[topic]], record)
                sink.flush()

            next_poll += INTERVAL
            delay = next_poll - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            else:  # a poll overran the whole interval: don't try to catch up with a burst of polls
                next_poll = time.monotonic()
    finally:
        close = getattr(sink, "close", None)
        if callable(close):
            close()


if __name__ == '__main__':
    if SINK_MODE == "kafka":
        sink = KafkaSink()
    else:
        sink = PrintSink(load_static())''
    main(sink)