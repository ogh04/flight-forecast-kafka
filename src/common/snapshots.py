"""Put the messages of one snapshot back together."""

import logging

log = logging.getLogger("snapshots")


class SnapshotAssembler:
    """Collect flights until the end markers of all the partitions have arrived.

    A snapshot is used only when it is complete, so a slow partition can never look like a
    drop in traffic. Flights are stored by aircraft id, so duplicates change nothing.
    """

    def __init__(self):
        self._open: dict[int, tuple[dict, set]] = {}
        self._last_done = 0

    @property
    def is_empty(self) -> bool:
        """True when no half-finished snapshot is waiting in memory."""
        return not self._open

    def add(self, message: dict) -> tuple[int, list[dict]] | None:
        """Returns (time, flights) when a snapshot becomes complete, otherwise None."""
        time = message["snapshot_time"]
        if time <= self._last_done:
            return None  # already finished: an old message was read again

        flights, markers = self._open.setdefault(time, ({}, set()))
        if message["type"] != "snapshot_end":
            flights[message["icao24"]] = message
            return None

        markers.add(message["partition"])
        if len(markers) < message["partitions"]:
            return None

        self._last_done = time
        for old in [t for t in self._open if t <= time]:
            if old < time:
                log.warning("Snapshot %d was never completed, it is ignored", old)
            del self._open[old]
        return time, list(flights.values())
