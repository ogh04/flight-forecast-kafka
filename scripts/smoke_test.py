"""Check that the real platform works. It only reads: it never sends a fake flight.

docker compose run --rm smoke-test
"""

import sys
import time

from confluent_kafka import TopicPartition

from src.common.kafka_io import make_consumer, read_last
from src.common.messages import find_error
from src.common.topics import ANALYTICS, DEAD_LETTER, FILTERED, GLOBAL_MODEL, RAW, TOPICS
from src.config.settings import settings
from src.consumers.filter_consumer import is_usable
from src.db.neo4j_handler import Neo4jHandler
from src.db.reader import FlightReader

MAX_AGE = 45 * 60  # seconds
TAIL = 12_000  # messages of one partition, about three snapshots
CLOCK_ERROR = 5 * 60  # a small difference between our clock and the clock of OpenSky is normal
CONSTRAINTS = {"aircraft_id", "country_name", "event_id", "snapshot_time"}


def positions(consumer, topic: str) -> list[tuple[int, int]]:
    """For each partition: the position of the oldest message that is kept, and of the next one to come."""
    partitions, _ = TOPICS[topic]
    return [consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10) for p in range(partitions)]


def check_topics() -> str:
    consumer = make_consumer("smoke-test", [RAW])
    try:
        found = {name: len(topic.partitions) for name, topic in consumer.list_topics(timeout=10).topics.items()}
        expected = {name: partitions for name, (partitions, _) in TOPICS.items()}
        wrong = {name: found.get(name, 0) for name in expected if found.get(name) != expected[name]}
        assert not wrong, f"wrong number of partitions: {wrong}"
        raw, broken = positions(consumer, RAW), positions(consumer, DEAD_LETTER)
    finally:
        consumer.close()
    counts = [high - low for low, high in raw]
    assert all(counts), f"a partition of {RAW} is empty: {counts}"
    # The filter is strict. If it refuses many messages, OpenSky changed something.
    # Count since the beginning: the two topics do not keep their messages for the same time.
    received, dead = (sum(high for _, high in places) for places in (raw, broken))
    assert dead <= received / 100, f"{dead} broken messages for {received} received, look at {DEAD_LETTER}"
    return f"{len(expected)} topics, messages in {RAW} per partition: {counts}, broken messages: {dead}"


def lost_flights(raw: list[dict], filtered: list[dict], snapshot_time: int) -> tuple[int, set[str]]:
    """How many flights of this snapshot were good, and which ones never came out of the filter."""
    good = {
        m["flight_id"]
        for m in raw
        if m.get("snapshot_time") == snapshot_time and not find_error(m) and m["type"] == "flight" and is_usable(m)
    }
    return len(good), good - {m["flight_id"] for m in filtered if m["type"] == "flight"}


def check_nothing_lost() -> str:
    """Take the last finished snapshot again from the raw topic, and look for each flight after the filter."""
    tails = [(read_last(RAW, TAIL, p), read_last(FILTERED, TAIL, p)) for p in range(TOPICS[RAW][0])]
    finished = [max(m["snapshot_time"] for m in out if m["type"] == "snapshot_end") for _, out in tails]
    results = [lost_flights(raw, out, min(finished)) for raw, out in tails]
    lost = set().union(*(missing for _, missing in results))
    assert not lost, f"{len(lost)} flights are lost, for example {sorted(lost)[:3]}"
    return f"the {sum(count for count, _ in results)} good flights of the last snapshot are all there"


def check_statistics() -> str:
    (summary,) = read_last(ANALYTICS, 1) or [None]
    assert summary, "no statistics yet, wait for the first snapshot"
    age = time.time() - summary["time"]
    assert age > -CLOCK_ERROR, f"the last snapshot is {-age / 60:.0f} minutes in the future, is this clock right?"
    assert age < MAX_AGE, f"the last snapshot is {age / 60:.0f} minutes old"
    return f"{summary['airborne']} aircraft in the air, {age / 60:.0f} minutes ago"


def check_database(reader: FlightReader) -> str:
    """Kafka and Neo4j must agree on the number of aircraft in the last snapshot."""
    names = {row["name"] for row in reader.read("SHOW CONSTRAINTS YIELD name")}
    assert names >= CONSTRAINTS, f"missing constraints: {CONSTRAINTS - names}"
    for _ in range(12):  # the storage may be a few seconds behind
        (summary,) = read_last(ANALYTICS, 1)
        expected = summary["airborne"] + summary["on_ground"]
        stored = len(reader.aircraft_now(summary["time"]))
        if stored == expected:
            break
        time.sleep(5)
    assert stored == expected, f"{expected} aircraft in Kafka but {stored} in Neo4j"
    return f"{stored} aircraft, the same number as in Kafka"


def check_learning() -> str:
    (model,) = read_last(GLOBAL_MODEL, 1) or [None]
    assert model, "no global model, is the aggregator running?"
    if model["round"] == 0:
        # One day of history for the inputs, then enough examples.
        hours = 24 + (settings.min_train_samples + settings.horizon_windows) * settings.window_seconds / 3600
        return f"round 0, normal during the first {hours:.0f} hours"
    return f"round {model['round']}, clients: {model['clients']}"


def main() -> int:
    database = Neo4jHandler()
    checks = {
        "Kafka topics": check_topics,
        "Filter": check_nothing_lost,
        "Statistics": check_statistics,
        "Neo4j": lambda: check_database(FlightReader(database.driver)),
        "Federated learning": check_learning,
    }
    failed = 0
    for name, check in checks.items():
        try:
            print(f"OK      {name}: {check()}")
        except Exception as error:
            failed += 1
            print(f"FAILED  {name}: {error}")
    database.close()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
