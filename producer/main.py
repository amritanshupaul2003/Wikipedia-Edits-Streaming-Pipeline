"""Copy the live Wikimedia recent-changes stream into Kafka, resuming after interruptions."""

import json
import logging
import os
import time

import requests
from confluent_kafka import Consumer, Producer, TopicPartition

from producer.sse import Event, parse_sse

log = logging.getLogger("producer")
STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
USER_AGENT = "wikipedia-edits-streaming-pipeline/1.0 (educational project)"
TOPIC = "edits"
ID_HEADER = "event-id"


def message_key(data: str) -> str | None:
    """Key by wiki. Bad JSON is still forwarded: Spark decides what is malformed."""
    try:
        return json.loads(data).get("wiki")
    except (ValueError, AttributeError):
        return None


def send(producer, event: Event) -> None:
    headers = [(ID_HEADER, event.id)] if event.id else None
    while True:
        try:
            producer.produce(TOPIC, key=message_key(event.data), value=event.data, headers=headers)
            break
        except BufferError:
            producer.poll(0.5)
    producer.poll(0)


def read_last_event_id(bootstrap: str) -> str | None:
    """Find the newest stream position saved in Kafka, so a restart loses nothing."""
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "producer-resume"})
    newest = (0, None)
    try:
        for partition in consumer.list_topics(TOPIC, timeout=30).topics[TOPIC].partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(TOPIC, partition), timeout=30)
            if high > low:
                consumer.assign([TopicPartition(TOPIC, partition, high - 1)])
                message = consumer.poll(30)
                if message is not None and message.error() is None:
                    headers = dict(message.headers() or [])
                    if ID_HEADER in headers:
                        candidate = (message.timestamp()[1], headers[ID_HEADER].decode())
                        newest = max(newest, candidate, key=lambda c: c[0])
    finally:
        consumer.close()
    return newest[1]


def run(producer, last_id: str | None) -> None:
    delay, sent, reported, started = 1, 0, 0, time.monotonic()
    while True:
        headers = {"User-Agent": USER_AGENT, "Accept": "text/event-stream"}
        if last_id:
            headers["Last-Event-ID"] = last_id
        try:
            with requests.get(STREAM_URL, headers=headers, stream=True, timeout=(10, 30)) as resp:
                resp.raise_for_status()
                log.info("Connected%s", ", resuming from the last event" if last_id else "")
                for event in parse_sse(resp.iter_lines(chunk_size=8192)):
                    send(producer, event)
                    last_id = event.id or last_id
                    sent, delay = sent + 1, 1
                    elapsed = time.monotonic() - started
                    if elapsed >= 30:
                        rate = (sent - reported) / elapsed
                        log.info("%.1f events/s, %d sent in total", rate, sent)
                        reported, started = sent, time.monotonic()
            log.warning("Stream ended, reconnecting")
        except requests.RequestException as exc:
            log.warning("Connection lost, retrying in %ds: %s", delay, exc)
        time.sleep(delay)
        delay = min(delay * 2, 60)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    bootstrap = os.environ["KAFKA_BOOTSTRAP"]
    producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "linger.ms": 50,
            "compression.type": "lz4",
            "error_cb": lambda error: log.error("Kafka: %s", error),
        }
    )
    try:
        run(producer, read_last_event_id(bootstrap))
    finally:
        producer.flush(10)


if __name__ == "__main__":
    main()
