"""Everything that writes to Neo4j."""

from neo4j import GraphDatabase

from src.config.settings import settings

SCHEMA = [
    "CREATE CONSTRAINT aircraft_id IF NOT EXISTS FOR (a:Aircraft) REQUIRE a.icao24 IS UNIQUE",
    "CREATE CONSTRAINT country_name IF NOT EXISTS FOR (c:Country) REQUIRE c.name IS UNIQUE",
    "CREATE CONSTRAINT event_id IF NOT EXISTS FOR (e:FlightEvent) REQUIRE e.flight_id IS UNIQUE",
    "CREATE CONSTRAINT snapshot_time IF NOT EXISTS FOR (s:TrafficSnapshot) REQUIRE s.time IS UNIQUE",
    "CREATE INDEX aircraft_last_seen IF NOT EXISTS FOR (a:Aircraft) ON (a.snapshot_time)",
    "CREATE INDEX event_time IF NOT EXISTS FOR (e:FlightEvent) ON (e.snapshot_time)",
]

# The last known state of each aircraft. The WHERE protects against an old message read again.
SAVE_AIRCRAFT = """
UNWIND $rows AS row
MERGE (a:Aircraft {icao24: row.icao24})
WITH a, row WHERE row.snapshot_time >= coalesce(a.snapshot_time, 0)
SET a.snapshot_time = row.snapshot_time, a.callsign = row.callsign,
    a.latitude = row.latitude, a.longitude = row.longitude, a.altitude = row.altitude,
    a.velocity = row.velocity, a.heading = row.heading, a.on_ground = row.on_ground
MERGE (c:Country {name: row.origin_country})
MERGE (a)-[:ORIGIN_FROM]->(c)
"""

# The history, only for a few countries (see AIRSPACES). MERGE on a fixed id: no duplicates.
SAVE_EVENTS = """
UNWIND $rows AS row
MATCH (a:Aircraft {icao24: row.icao24})
MERGE (e:FlightEvent {flight_id: row.flight_id})
SET e.snapshot_time = row.snapshot_time, e.position_time = row.position_time,
    e.latitude = row.latitude, e.longitude = row.longitude, e.altitude = row.altitude,
    e.velocity = row.velocity, e.heading = row.heading, e.on_ground = row.on_ground
MERGE (a)-[:HAS_EVENT]->(e)
"""

SAVE_SNAPSHOTS = """
UNWIND $rows AS row
MERGE (s:TrafficSnapshot {time: row.time})
SET s += row
"""

DELETE_EVENTS = """
MATCH (e:FlightEvent) WHERE e.snapshot_time < $before
WITH e LIMIT 10000
DETACH DELETE e
RETURN count(*) AS deleted
"""


class Neo4jHandler:
    def __init__(self, driver=None):
        self.driver = driver or GraphDatabase.driver(
            settings.neo4j_uri,
            auth=(settings.neo4j_user, settings.neo4j_password.get_secret_value()),
        )

    def close(self) -> None:
        self.driver.close()

    def create_constraints(self) -> None:
        with self.driver.session() as session:
            for query in SCHEMA:
                session.run(query).consume()

    def _write(self, query: str, rows: list[dict]) -> None:
        """One query for the whole batch, not one per flight. The driver retries if needed."""
        if rows:
            with self.driver.session() as session:
                session.execute_write(lambda tx: tx.run(query, rows=rows).consume())

    def save_flights(self, flights: list[dict]) -> None:
        # The same aircraft can appear twice in a batch: keep its newest state.
        newest = {}
        for flight in flights:
            known = newest.get(flight["icao24"])
            if known is None or flight["snapshot_time"] >= known["snapshot_time"]:
                newest[flight["icao24"]] = flight
        self._write(SAVE_AIRCRAFT, list(newest.values()))
        self._write(SAVE_EVENTS, [f for f in flights if f["keep_history"]])

    def save_snapshots(self, snapshots: list[dict]) -> None:
        # Neo4j cannot store a list of pairs in one property, so the countries are left out.
        self._write(SAVE_SNAPSHOTS, [{k: v for k, v in s.items() if k != "top_countries"} for s in snapshots])

    def delete_events_before(self, before: int) -> int:
        """Delete in small steps, so that one huge transaction never fills the memory."""
        total = 0
        with self.driver.session() as session:
            while True:
                deleted = session.execute_write(lambda tx: tx.run(DELETE_EVENTS, before=before).single()["deleted"])
                total += deleted
                if deleted == 0:
                    return total
