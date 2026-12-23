"""Small helpers so that every program talks to Kafka in the same safe way."""

import json
import logging
import signal
import threading
import time
from collections.abc import Iterator

from confluent_kafka import OFFSET_BEGINNING, OFFSET_END, Consumer, KafkaError, KafkaException, Producer, TopicPartition

from src.config.settings import settings

log = logging.getLogger("kafka")


def setup_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("neo4j.notifications").setLevel(logging.WARNING)  # it says "already exists" at every start


def stop_on_signal() -> threading.Event:
    """Ctrl+C sends SIGINT and `docker stop` sends SIGTERM. Both must stop the program cleanly."""
    stop = threading.Event()
    for name in (signal.SIGINT, signal.SIGTERM):
        signal.signal(name, lambda *_: stop.set())
    return stop


def to_json(value: dict) -> bytes:
    return json.dumps(value, separators=(",", ":")).encode()


def from_json(raw: bytes | None) -> dict | None:
    """None if the message is not a JSON object. A bad message must never stop a consumer."""
    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        return None
    return value if isinstance(value, dict) else None


class SafeProducer:
    """Sends in batches and counts the failures. Nothing is considered sent before flush()."""

    def __init__(self):
        self._producer = Producer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "enable.idempotence": True,  # a retry cannot create a duplicate or change the order
                "compression.type": "zstd",
                "linger.ms": 50,  # wait a little to send bigger batches
            }
        )
        self._failed = 0

    def _on_delivery(self, error, message) -> None:
        if error is not None:
            self._failed += 1
            log.error("Delivery failed on %s: %s", message.topic(), error)

    def send(
        self, topic: str, value: dict | bytes, key: str | None = None, partition: int = -1, headers: dict | None = None
    ) -> None:
        payload = value if isinstance(value, bytes) else to_json(value)
        while True:
            try:
                self._producer.produce(topic, payload, key, partition, self._on_delivery, headers=headers or {})
                break
            except BufferError:  # local queue full: let it send, then try again
                self._producer.poll(0.5)
        self._producer.poll(0)

    def flush(self) -> None:
        """Wait until everything is confirmed. Raises if a message was lost."""
        waiting = self._producer.flush(30)
        failed, self._failed = self._failed, 0
        if waiting or failed:
            raise KafkaException(f"{waiting} messages not confirmed, {failed} failed")

    def partition_count(self, topic: str) -> int:
        metadata = self._producer.list_topics(topic, timeout=10).topics[topic]
        if metadata.error or not metadata.partitions:
            raise KafkaException(f"Topic {topic} is not available")
        return len(metadata.partitions)


def make_consumer(group_id: str, topics: list[str]) -> Consumer:
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",  # a new group starts from the oldest message
            "enable.auto.commit": False,  # we commit ourselves, after the work is done
            "session.timeout.ms": 10_000,  # replace a crashed program after 10 s (45 s by default)
        }
    )
    consumer.subscribe(topics)
    return consumer


def poll_batch(consumer: Consumer, size: int = 500, timeout: float = 1.0) -> list:
    messages = []
    for message in consumer.consume(size, timeout):
        if message.error():
            log.warning("Consumer error: %s", message.error())
        else:
            messages.append(message)
    return messages


def run_batches(consumer: Consumer, handle, stop: threading.Event) -> None:
    """Read a batch, do the work, then commit.

    If the program dies during the work, the batch is read again: no message is lost, but some may
    be processed twice ("at least once"). So every handler must accept duplicates.

    A handler returns False when it still keeps a half-finished snapshot in memory. Then nothing
    is committed: after a crash, the snapshot is read again from its beginning.
    """
    try:
        while not stop.is_set():
            messages = poll_batch(consumer)
            if messages and handle(messages) is not False:
                consumer.commit(asynchronous=False)
    finally:
        consumer.close()


def _consumer_without_group() -> Consumer:
    return Consumer(
        {"bootstrap.servers": settings.kafka_bootstrap_servers, "group.id": "unused", "enable.auto.commit": False}
    )


def _values(messages: list) -> list[dict]:
    return [value for value in (from_json(m.value()) for m in messages) if value is not None]


class TopicReader:
    """Reads a one-partition topic from its first message, without a consumer group.

    Used for the global model: every client needs every message, so sharing a group would be wrong.
    """

    def __init__(self, topic: str):
        self._consumer = _consumer_without_group()
        self._consumer.assign([TopicPartition(topic, 0, OFFSET_BEGINNING)])

    def read(self) -> list[dict]:
        """The new messages since the last call. It does not wait."""
        return _values(poll_batch(self._consumer, timeout=0.0))

    def close(self) -> None:
        self._consumer.close()


# Kafka answers this for a moment after a topic is created or after a server restarts.
NOT_READY = {KafkaError.NOT_LEADER_FOR_PARTITION, KafkaError.LEADER_NOT_AVAILABLE, KafkaError.UNKNOWN_TOPIC_OR_PART}


def _first_and_next(consumer: Consumer, partition: TopicPartition, tries: int = 10) -> tuple[int, int]:
    """The position of the oldest message, and of the next one to come. It waits if Kafka is not ready."""
    while True:
        tries -= 1
        try:
            return consumer.get_watermark_offsets(partition, timeout=10)
        except KafkaException as error:
            if error.args[0].code() not in NOT_READY or tries == 0:
                raise
            time.sleep(1)


def read_last(topic: str, count: int, partition: int = 0) -> list[dict]:
    """The last messages of one partition, oldest first."""
    consumer = _consumer_without_group()
    try:
        low, high = _first_and_next(consumer, TopicPartition(topic, partition))
        available = min(count, high - low)
        if available == 0:
            return []
        consumer.assign([TopicPartition(topic, partition, high - available)])
        return _values(poll_batch(consumer, size=available, timeout=3.0 + available / 1000))
    finally:
        consumer.close()


def follow(topic: str) -> Iterator[dict | None]:
    """The new messages of a one-partition topic, for ever. None when nothing came for one second."""
    consumer = _consumer_without_group()
    try:
        consumer.assign([TopicPartition(topic, 0, OFFSET_END)])
        while True:
            yield from _values(poll_batch(consumer, size=1)) or [None]
    finally:
        consumer.close()
