"""The real queries on a real Neo4j. Used by GitHub Actions, skipped on your computer.

It writes and deletes data, so never point it at the database of the platform.
"""

import os

import pytest

from src.common.areas import AIRSPACES
from src.db.neo4j_handler import Neo4jHandler
from src.db.reader import FlightReader

pytestmark = pytest.mark.skipif(not os.environ.get("TEST_NEO4J_URI"), reason="TEST_NEO4J_URI is not set")


@pytest.fixture
def database():
    from neo4j import GraphDatabase

    driver = GraphDatabase.driver(os.environ["TEST_NEO4J_URI"])  # the CI database has no password
    handler = Neo4jHandler(driver)
    handler.create_constraints()
    yield handler
    handler.close()


def test_write_twice_read_and_delete(database, snapshot):
    flights = [f | {"keep_history": True} for f in snapshot.flights]
    old = [
        f | {"snapshot_time": f["snapshot_time"] - 60, "altitude": 1, "flight_id": f["flight_id"] + "-old"}
        for f in flights
    ]
    for batch in (flights, flights, old):  # a batch read twice, then an old message again
        database.save_flights(batch)
    for airborne in (1, 26):
        database.save_snapshots([{"time": snapshot.time, "airborne": airborne}])

    reader = FlightReader(database.driver)
    stored = {row["icao24"]: row for row in reader.aircraft_now(snapshot.time)}
    assert {i: row["altitude_m"] for i, row in stored.items()} == {f["icao24"]: f["altitude"] for f in flights}
    assert reader.latest_traffic() == {"time": snapshot.time, "airborne": 26}
    assert 0 < len(reader.aircraft_now(snapshot.time, AIRSPACES["Morocco"])) < 27

    assert database.delete_events_before(snapshot.time) == 27
    assert database.delete_events_before(snapshot.time + 1) == 27
