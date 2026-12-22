"""Everything the web server reads from Neo4j."""

from neo4j import READ_ACCESS

from src.common.areas import Box

WORLD = Box(-90, 90, -180, 180)

LATEST_TRAFFIC = "MATCH (s:TrafficSnapshot) RETURN s {.*} AS snapshot ORDER BY s.time DESC LIMIT 1"

TRAFFIC_HISTORY = "MATCH (s:TrafficSnapshot) WHERE s.time >= $since RETURN s {.*} AS snapshot ORDER BY s.time"

AIRCRAFT_NOW = """
MATCH (a:Aircraft)-[:ORIGIN_FROM]->(c:Country)
WHERE a.snapshot_time >= $time
  AND a.latitude >= $lat_min AND a.latitude < $lat_max
  AND a.longitude >= $lon_min AND a.longitude < $lon_max
RETURN a.icao24 AS icao24, a.callsign AS callsign, c.name AS country,
       a.latitude AS latitude, a.longitude AS longitude, a.altitude AS altitude_m,
       a.velocity AS speed_kmh, a.heading AS heading, a.on_ground AS on_ground
"""


class FlightReader:
    def __init__(self, driver):
        self.driver = driver

    def read(self, query: str, **parameters) -> list[dict]:
        with self.driver.session(default_access_mode=READ_ACCESS) as session:
            return [record.data() for record in session.run(query, parameters)]

    def latest_traffic(self) -> dict | None:
        rows = self.read(LATEST_TRAFFIC)
        return rows[0]["snapshot"] if rows else None

    def traffic_since(self, since: int) -> list[dict]:
        return [row["snapshot"] for row in self.read(TRAFFIC_HISTORY, since=since)]

    def aircraft_now(self, time: int, box: Box = WORLD) -> list[dict]:
        """The aircraft seen in the last snapshot. An aircraft that has landed must disappear."""
        return self.read(AIRCRAFT_NOW, time=time, **box._asdict())
