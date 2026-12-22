"""What is sent to Neo4j, with a fake driver. The real queries run in scripts/smoke_test.py."""

import threading

import pytest
from conftest import Message

from src.common.kafka_io import run_batches, to_json
from src.common.topics import ANALYTICS, FILTERED
from src.consumers.neo4j_consumer import Storage
from src.db.neo4j_handler import DELETE_EVENTS, SAVE_AIRCRAFT, SAVE_EVENTS, SAVE_SNAPSHOTS, Neo4jHandler


class FakeNeo4j:
    """Driver, session, transaction and result at the same time: it only remembers the queries."""

    def __init__(self, deleted=()):
        self.queries = []
        self.deleted = list(deleted)

    def session(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def execute_write(self, work):
        return work(self)

    def run(self, query, **parameters):
        self.queries.append((query, parameters))
        return self

    def consume(self):
        pass

    def single(self):
        return {"deleted": self.deleted.pop(0) if self.deleted else 0}

    def rows(self, wanted):
        return [parameters["rows"] for query, parameters in self.queries if query == wanted]


def messages(flights):
    return [Message(to_json(f), FILTERED) for f in flights]


def test_a_batch_is_one_query_not_one_per_flight(snapshot):
    database = FakeNeo4j()
    Storage(Neo4jHandler(database)).handle(messages(snapshot.flights))
    assert [query for query, _ in database.queries] == [SAVE_AIRCRAFT, SAVE_EVENTS]
    assert len(database.rows(SAVE_AIRCRAFT)[0]) == 27


def test_only_the_newest_state_of_an_aircraft_is_written(snapshot):
    flight = snapshot.flights[0]
    later = flight | {"snapshot_time": flight["snapshot_time"] + 120, "altitude": 5000}
    database = FakeNeo4j()
    Storage(Neo4jHandler(database)).handle(messages([later, flight]))
    assert [row["altitude"] for row in database.rows(SAVE_AIRCRAFT)[0]] == [5000]
    assert len(database.rows(SAVE_EVENTS)[0]) == 2  # the history keeps both


def test_history_is_kept_only_for_the_dashboard_airspaces(snapshot):
    over_japan = snapshot.flights[0] | {"icao24": "japan", "latitude": 35.7, "longitude": 139.7}
    database = FakeNeo4j()
    Storage(Neo4jHandler(database)).handle(messages([over_japan]))
    assert len(database.rows(SAVE_AIRCRAFT)[0]) == 1
    assert database.rows(SAVE_EVENTS) == []


def test_old_events_are_deleted_step_by_step():
    database = FakeNeo4j(deleted=[10_000, 10_000, 5])
    summary = {"time": 1_000_000, "airborne": 10, "top_countries": [["Morocco", 10]]}
    Storage(Neo4jHandler(database)).handle([Message(to_json(summary), ANALYTICS)])
    assert database.rows(SAVE_SNAPSHOTS) == [[{"time": 1_000_000, "airborne": 10}]]
    deletions = [parameters for query, parameters in database.queries if query == DELETE_EVENTS]
    assert deletions == [{"before": 1_000_000 - 7200}] * 4  # until nothing is left


def test_if_neo4j_is_down_the_batch_stays_in_kafka(snapshot):
    class BrokenNeo4j(FakeNeo4j):
        def execute_write(self, work):
            raise ConnectionError("Neo4j is down")

    class FakeConsumer:
        committed = closed = False

        def consume(self, *_):
            return messages(snapshot.flights)

        def commit(self, **_):
            self.committed = True

        def close(self):
            self.closed = True

    consumer = FakeConsumer()
    with pytest.raises(ConnectionError):
        run_batches(consumer, Storage(Neo4jHandler(BrokenNeo4j())).handle, threading.Event())
    assert consumer.closed and not consumer.committed
