"""Print the messages of a topic. Useful to look inside Kafka.

python -m src.consumers.flight_consumer flights.alerts
"""

import sys
from uuid import uuid4

from src.common.kafka_io import make_consumer, run_batches, setup_logging, stop_on_signal
from src.common.topics import FILTERED


def show(messages: list) -> None:
    for message in messages:
        key = (message.key() or b"-").decode()
        print(f"partition {message.partition()} | key {key} | {message.value().decode(errors='replace')}")


if __name__ == "__main__":
    setup_logging()
    topic = sys.argv[1] if len(sys.argv) > 1 else FILTERED
    # A new group each time: this tool must not take messages from the real consumers.
    run_batches(make_consumer(f"inspect-{uuid4()}", [topic]), show, stop_on_signal())
