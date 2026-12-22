from neo4j import GraphDatabase


class Neo4jHandler:
    def __init__(self, uri="bolt://localhost:7687", username="neo4j", password="password123"):
        self.driver = GraphDatabase.driver(uri, auth=(username, password))

    def close(self):
        self.driver.close()

    def create_constraints(self):
        """
        Create constraints to avoid duplicate nodes.
        Safe to run multiple times.
        """

        queries = [
            """
            CREATE CONSTRAINT aircraft_icao24_unique IF NOT EXISTS
            FOR (a:Aircraft)
            REQUIRE a.icao24 IS UNIQUE
            """,
            """
            CREATE CONSTRAINT country_name_unique IF NOT EXISTS
            FOR (c:Country)
            REQUIRE c.name IS UNIQUE
            """,
            """
            CREATE CONSTRAINT flight_event_id_unique IF NOT EXISTS
            FOR (e:FlightEvent)
            REQUIRE e.flight_id IS UNIQUE
            """
        ]

        with self.driver.session() as session:
            for query in queries:
                session.run(query)

    def save_flight_event(self, flight):
        """
        Save one clean flight event into Neo4j.

        Graph model:
        (:Aircraft)-[:ORIGIN_FROM]->(:Country)
        (:Aircraft)-[:HAS_EVENT]->(:FlightEvent)

        This version keeps all fields needed for:
        - dashboard map
        - analytics
        - airspace filtering by latitude/longitude
        - Airspace Next-Window Traffic Prediction
        - FL evaluation from historical Neo4j data
        """

        query = """
        MERGE (a:Aircraft {icao24: $icao24})
        SET 
            a.last_callsign = $callsign,
            a.last_seen_at = $processed_at

        MERGE (c:Country {name: $origin_country})

        MERGE (a)-[:ORIGIN_FROM]->(c)

        MERGE (e:FlightEvent {flight_id: $flight_id})
        SET
            e.timestamp = $timestamp,
            e.processed_at = $processed_at,
            e.icao24 = $icao24,
            e.callsign = $callsign,
            e.origin_country = $origin_country,
            e.latitude = $latitude,
            e.longitude = $longitude,
            e.altitude = $altitude,
            e.velocity = $velocity,
            e.heading = $heading,
            e.vertical_rate = $vertical_rate,
            e.on_ground = $on_ground,
            e.data_source = $data_source,
            e.data_quality = $data_quality

        MERGE (a)-[:HAS_EVENT]->(e)
        """

        with self.driver.session() as session:
            session.run(
                query,
                flight_id=flight.get("flight_id"),
                timestamp=flight.get("timestamp"),
                processed_at=flight.get("processed_at"),
                icao24=flight.get("icao24", "Unknown"),
                callsign=flight.get("callsign", "Unknown"),
                origin_country=flight.get("origin_country", "Unknown"),
                latitude=float(flight.get("latitude", 0) or 0),
                longitude=float(flight.get("longitude", 0) or 0),
                altitude=float(flight.get("altitude", 0) or 0),
                velocity=float(flight.get("velocity", 0) or 0),
                heading=float(flight.get("heading", 0) or 0),
                vertical_rate=float(flight.get("vertical_rate", 0) or 0),
                on_ground=bool(flight.get("on_ground", False)),
                data_source=flight.get("data_source", "unknown"),
                data_quality=flight.get("data_quality", "clean")
            )