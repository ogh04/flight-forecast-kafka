"""Check every raw message, then share it: valid flights, region topics, or dead letter."""

import logging
from collections import Counter

from src.common.areas import FL_REGIONS, region_of
from src.common.kafka_io import SafeProducer, from_json, make_consumer, run_batches, setup_logging, stop_on_signal
from src.common.messages import find_error
from src.common.topics import DEAD_LETTER, FILTERED, RAW, region_topic

log = logging.getLogger("filter")

MAX_POSITION_AGE = 60  # seconds. At 900 km/h an aircraft moves 15 km in one minute.

# A federated client receives only what it needs to count the traffic.
REGION_FIELDS = ("type", "snapshot_time", "icao24", "on_ground")


def is_usable(flight: dict) -> bool:
    """A correct message can still be useless: no position, or a position that is too old."""
    if flight["latitude"] is None or flight["longitude"] is None or flight["position_time"] is None:
        return False
    return flight["snapshot_time"] - flight["position_time"] <= MAX_POSITION_AGE


class FlightFilter:
    def __init__(self, producer: SafeProducer):
        self.producer = producer
        self.counts = Counter()

    def handle(self, messages: list) -> None:
        for message in messages:
            self.route(message.value(), from_json(message.value()), message.partition())
        self.producer.flush()  # confirm the output before the input is committed

    def route(self, raw: bytes, flight: dict | None, partition: int) -> None:
        error = find_error(flight)
        if error:
            self.counts["dead_letter"] += 1
            self.producer.send(DEAD_LETTER, raw or b"", headers={"error": error})
            return

        if flight["type"] == "snapshot_end":
            # Same partition number in and out: the marker stays behind the flights it closes.
            self.producer.send(FILTERED, flight, partition=partition)
            for region in FL_REGIONS:
                self.producer.send(region_topic(region), flight)
            log.info("Totals: %s", dict(self.counts))
            return

        if not is_usable(flight):
            self.counts["no_recent_position"] += 1
            return

        self.counts["valid"] += 1
        self.producer.send(FILTERED, flight, key=flight["icao24"], partition=partition)
        region = region_of(flight["latitude"], flight["longitude"])
        if region:
            self.producer.send(region_topic(region), {f: flight[f] for f in REGION_FIELDS})


if __name__ == "__main__":
    setup_logging()
    run_batches(make_consumer("flight-filter", [RAW]), FlightFilter(SafeProducer()).handle, stop_on_signal())
