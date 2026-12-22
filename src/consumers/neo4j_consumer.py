"""Store flights and traffic statistics in Neo4j."""

import logging

from src.common.areas import in_dashboard_airspace
from src.common.kafka_io import from_json, make_consumer, run_batches, setup_logging, stop_on_signal
from src.common.topics import ANALYTICS, FILTERED
from src.config.settings import settings
from src.db.neo4j_handler import Neo4jHandler

log = logging.getLogger("storage")

CLEANUP_EVERY = 600  # seconds


class Storage:
    def __init__(self, database: Neo4jHandler):
        self.database = database
        self._last_cleanup = 0

    def handle(self, messages: list) -> None:
        flights, snapshots = [], []
        for message in messages:
            value = from_json(message.value())
            if value is None:
                continue
            if message.topic() == ANALYTICS:
                snapshots.append(value)
            elif value["type"] == "flight":
                value["keep_history"] = in_dashboard_airspace(value["latitude"], value["longitude"])
                flights.append(value)

        # If Neo4j is down this raises, the batch is not committed, and it is read again later.
        self.database.save_flights(flights)
        self.database.save_snapshots(snapshots)
        for snapshot in snapshots:
            self.cleanup(snapshot["time"])

    def cleanup(self, now: int) -> None:
        if now - self._last_cleanup >= CLEANUP_EVERY:
            deleted = self.database.delete_events_before(now - int(settings.event_retention_hours * 3600))
            self._last_cleanup = now
            log.info("Deleted %d old events", deleted)


if __name__ == "__main__":
    setup_logging()
    database = Neo4jHandler()
    database.create_constraints()
    try:
        run_batches(make_consumer("neo4j-storage", [FILTERED, ANALYTICS]), Storage(database).handle, stop_on_signal())
    finally:
        database.close()
