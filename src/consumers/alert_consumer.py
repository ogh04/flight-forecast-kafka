"""Watch the valid flights and publish an alert when something is really unusual."""

import logging

from src.common.kafka_io import SafeProducer, from_json, make_consumer, run_batches, setup_logging, stop_on_signal
from src.common.topics import ALERTS, FILTERED

log = logging.getLogger("alerts")

# International transponder codes that pilots select in an emergency.
EMERGENCY_CODES = {"7500": "unlawful interference", "7600": "radio failure", "7700": "emergency"}

FAST_DESCENT = -30  # m/s, about 6,000 feet per minute. A normal descent is around -10.
LOW_ALTITUDE = 300  # metres
LOW_AND_FAST = 550  # km/h. Airliners land at 250-300 km/h.

COOLDOWN = 1800  # seconds without repeating the same alert for the same aircraft


def detect(flight: dict) -> list[tuple[str, str, str]]:
    """(type, severity, message) for each problem. A missing value never creates an alert."""
    found = []
    code = flight.get("squawk")
    if code in EMERGENCY_CODES:
        found.append(("EMERGENCY_CODE", "HIGH", f"Code {code}: {EMERGENCY_CODES[code]}"))
    if flight["on_ground"]:
        return found

    altitude, velocity = flight.get("altitude"), flight.get("velocity")
    vertical_rate = flight.get("vertical_rate")
    if vertical_rate is not None and vertical_rate <= FAST_DESCENT:
        found.append(("FAST_DESCENT", "MEDIUM", f"Descending at {vertical_rate:.0f} m/s"))
    # Some sensors send exactly 0 m when they do not know the altitude, even at 660 km/h.
    if altitude and velocity is not None and altitude < LOW_ALTITUDE and velocity > LOW_AND_FAST:
        found.append(("LOW_AND_FAST", "MEDIUM", f"{velocity:.0f} km/h at {altitude:.0f} m"))
    return found


class AlertDetector:
    def __init__(self, producer: SafeProducer):
        self.producer = producer
        self._last_sent: dict[tuple[str, str], int] = {}  # (aircraft, alert type) -> time

    def handle(self, messages: list) -> None:
        for message in messages:
            flight = from_json(message.value())
            if flight and flight["type"] == "flight":
                self.check(flight)
        self.producer.flush()

    def check(self, flight: dict) -> None:
        now = flight["snapshot_time"]
        for kind, severity, text in detect(flight):
            key = (flight["icao24"], kind)
            if now - self._last_sent.get(key, 0) < COOLDOWN:
                continue
            self._last_sent[key] = now
            alert = {
                "alert_id": f"{kind}-{flight['flight_id']}",
                "time": now,
                "type": kind,
                "severity": severity,
                "message": text,
                "icao24": flight["icao24"],
                "callsign": flight["callsign"],
                "latitude": flight["latitude"],
                "longitude": flight["longitude"],
            }
            self.producer.send(ALERTS, alert, key=flight["icao24"])
            log.warning("%s %s: %s", severity, flight["callsign"] or flight["icao24"], text)

        # Forget the old entries, otherwise the memory grows for ever.
        if len(self._last_sent) > 10_000:
            self._last_sent = {k: t for k, t in self._last_sent.items() if now - t < COOLDOWN}


if __name__ == "__main__":
    setup_logging()
    run_batches(make_consumer("flight-alerts", [FILTERED]), AlertDetector(SafeProducer()).handle, stop_on_signal())
