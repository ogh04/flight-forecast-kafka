"""Record the flights of one day for the animated map of the web page.

python -m scripts.export_flights 2026-12-17

One position every 10 minutes for each aircraft, rounded to about 5 km. No aircraft name is saved.
The file is made of flights: first frame (1 byte), number of frames (1), latitude (2), longitude (2),
then for each next frame the small move in latitude (1) and longitude (1), in 1/20 of a degree.
"""

import logging
import struct
import sys
from datetime import date
from pathlib import Path

from scripts.import_history import SNAPSHOT_EVERY, WINDOW, last_positions, midnight, read_aircraft
from src.common.kafka_io import setup_logging

log = logging.getLogger("export")

OUTPUT = Path("web/data/flights.bin")
STEPS = 20  # per degree
PER_WINDOW = WINDOW // SNAPSHOT_EVERY
MIDDLE = PER_WINDOW // 2  # we keep the picture in the middle of each window
LARGEST_MOVE = 127  # what one byte can hold: 6 degrees in 10 minutes, more than any airliner

Place = tuple[int, int]


def move(first: Place, second: Place) -> Place:
    """From one place to the next, by the short way around the world."""
    half = 180 * STEPS
    return second[0] - first[0], (second[1] - first[1] + half) % (2 * half) - half


def cut_flights(places: dict[int, Place]) -> list[tuple[int, list[Place]]]:
    """Cut where the aircraft disappears for a while, or jumps because of a wrong position."""
    flights: list[tuple[int, list[Place]]] = []
    for frame in sorted(places):
        if flights:
            first, path = flights[-1]
            if first + len(path) == frame and max(map(abs, move(path[-1], places[frame]))) <= LARGEST_MOVE:
                path.append(places[frame])
                continue
        flights.append((frame, [places[frame]]))
    return [(first, path) for first, path in flights if len(path) > 1]


def encode(first: int, path: list[Place]) -> bytes:
    moves = [value for a, b in zip(path, path[1:], strict=False) for value in move(a, b)]
    return struct.pack(f"<BBhh{len(moves)}b", first, len(path), *path[0], *moves)


def main(day: date) -> None:
    result = bytearray()
    aircraft = flights = 0
    for content in read_aircraft(day):
        snapshots, positions = last_positions(content, midnight(day))
        places = {
            int(s) // PER_WINDOW: (round(latitude * STEPS), round(longitude * STEPS))
            for s, (latitude, longitude) in zip(snapshots, positions, strict=True)
            if s % PER_WINDOW == MIDDLE
        }
        paths = cut_flights(places)
        for first, path in paths:
            result += encode(first, path)
        flights += len(paths)
        aircraft += bool(paths)
    OUTPUT.write_bytes(result)
    log.info("%d aircraft, cut in %d pieces, %.1f MB", aircraft, flights, len(result) / 1e6)


if __name__ == "__main__":
    setup_logging()
    main(date.fromisoformat(sys.argv[1]))
