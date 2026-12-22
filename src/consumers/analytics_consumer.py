"""One line of statistics for each complete snapshot of the sky."""

import logging
from collections import Counter
from statistics import fmean

from src.common.areas import FL_REGIONS, region_of
from src.common.kafka_io import SafeProducer, from_json, make_consumer, run_batches, setup_logging, stop_on_signal
from src.common.snapshots import SnapshotAssembler
from src.common.topics import ANALYTICS, FILTERED

log = logging.getLogger("analytics")


def mean_of(flights: list[dict], field: str) -> float | None:
    """Average of the known values only. Counting a missing value as 0 would lower the result."""
    values = [f[field] for f in flights if f[field] is not None]
    return round(fmean(values), 1) if values else None


def summarise(time: int, flights: list[dict]) -> dict:
    airborne = [f for f in flights if not f["on_ground"]]
    regions = Counter(region_of(f["latitude"], f["longitude"]) for f in airborne)
    return {
        "time": time,
        "airborne": len(airborne),
        "on_ground": len(flights) - len(airborne),
        "average_altitude_m": mean_of(airborne, "altitude"),
        "average_speed_kmh": mean_of(airborne, "velocity"),
        "top_countries": Counter(f["origin_country"] for f in airborne).most_common(10),
        **{region: regions[region] for region in FL_REGIONS},
    }


class Analytics:
    def __init__(self, producer: SafeProducer):
        self.producer = producer
        self.assembler = SnapshotAssembler()

    def handle(self, messages: list) -> bool:
        for message in messages:
            value = from_json(message.value())
            complete = self.assembler.add(value) if value else None
            if complete:
                summary = summarise(*complete)
                self.producer.send(ANALYTICS, summary, key="world")
                log.info("%d aircraft in the air", summary["airborne"])
        self.producer.flush()
        return self.assembler.is_empty  # do not commit in the middle of a snapshot


if __name__ == "__main__":
    setup_logging()
    run_batches(make_consumer("flight-analytics", [FILTERED]), Analytics(SafeProducer()).handle, stop_on_signal())
