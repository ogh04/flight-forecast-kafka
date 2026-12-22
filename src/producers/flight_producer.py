"""Read the live position of every aircraft from OpenSky and publish it to Kafka."""

import logging
import time
from dataclasses import dataclass

import requests

from src.common.kafka_io import SafeProducer, setup_logging, stop_on_signal
from src.common.topics import RAW
from src.config.settings import settings

log = logging.getLogger("producer")

TOKEN_URL = "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"
STATES_URL = "https://opensky-network.org/api/states/all"

# OpenSky limits: one request for the whole world costs 4 credits.
CREDITS_PER_REQUEST = 4
DAILY_CREDITS_ANONYMOUS = 400
DAILY_CREDITS_ACCOUNT = 4000


@dataclass
class Snapshot:
    """All the aircraft in the sky at one moment."""

    time: int
    flights: list[dict]


class RateLimited(Exception):
    def __init__(self, retry_after: int):
        super().__init__(f"OpenSky daily credits used, retry in {retry_after} seconds")
        self.retry_after = retry_after


def poll_interval(has_account: bool, override: int = 0) -> int:
    """Seconds between two requests, so that the daily credits last the whole day."""
    if override > 0:
        return override
    credits = DAILY_CREDITS_ACCOUNT if has_account else DAILY_CREDITS_ANONYMOUS
    requests_per_day = credits // CREDITS_PER_REQUEST
    return int(86_400 / requests_per_day * 1.05)  # 5% of margin


def parse_state(state: list, snapshot_time: int) -> dict:
    """Turn one OpenSky row into a message. A missing value stays None: it is not zero."""
    velocity = state[9]
    return {
        "type": "flight",
        # Same aircraft + same snapshot = same id, so a message sent twice can be recognised.
        "flight_id": f"{state[0]}-{snapshot_time}",
        "snapshot_time": snapshot_time,  # when OpenSky took the picture of the sky
        "position_time": state[3],  # when this aircraft really sent its position
        "icao24": state[0],
        "callsign": (state[1] or "").strip() or None,
        "origin_country": state[2],
        "longitude": state[5],
        "latitude": state[6],
        "altitude": state[7],  # metres
        "on_ground": bool(state[8]),
        "velocity": None if velocity is None else round(velocity * 3.6, 1),  # m/s -> km/h
        "heading": state[10],
        "vertical_rate": state[11],  # m/s
        "squawk": state[14],  # transponder code, 7700 = emergency
    }


class OpenSkyClient:
    def __init__(self):
        self._client_id = settings.opensky_client_id
        self._client_secret = settings.opensky_client_secret.get_secret_value()
        self._token = None
        self._token_expires = 0.0

    @property
    def has_account(self) -> bool:
        return bool(self._client_id and self._client_secret)

    def _headers(self) -> dict:
        if not self.has_account:
            return {}
        if time.time() >= self._token_expires:
            response = requests.post(
                TOKEN_URL,
                data={
                    "grant_type": "client_credentials",
                    "client_id": self._client_id,
                    "client_secret": self._client_secret,
                },
                timeout=20,
            )
            response.raise_for_status()
            body = response.json()
            self._token = body["access_token"]
            self._token_expires = time.time() + body.get("expires_in", 1800) - 60
        return {"Authorization": f"Bearer {self._token}"}

    def fetch(self) -> Snapshot:
        response = requests.get(STATES_URL, headers=self._headers(), timeout=30)
        if response.status_code == 429:
            raise RateLimited(int(response.headers.get("X-Rate-Limit-Retry-After-Seconds", 900)))
        if response.status_code == 401:
            self._token_expires = 0.0  # ask for a new token next time
        response.raise_for_status()
        body = response.json()
        return Snapshot(body["time"], [parse_state(s, body["time"]) for s in body["states"] or []])


def lost_half_of_the_sky(snapshot: Snapshot, last: Snapshot | None) -> bool:
    """The antennas failed, not the airlines: half of the world's aircraft cannot land in a few minutes.

    After one hour we accept the new level, because it can be a real change of the source.
    """
    if last is None or snapshot.time - last.time > 3600:
        return False
    return len(snapshot.flights) < len(last.flights) / 2


def publish(snapshot: Snapshot, producer: SafeProducer) -> None:
    """Send every aircraft, then one "end of snapshot" marker on each partition.

    The key is the aircraft id, so all its messages go to the same partition and stay in order.
    The markers tell the readers that the snapshot is complete. If a message is lost, flush()
    raises, no marker is sent, and the readers ignore this snapshot.
    """
    for flight in snapshot.flights:
        producer.send(RAW, flight, key=flight["icao24"])
    producer.flush()

    partitions = producer.partition_count(RAW)
    for partition in range(partitions):
        marker = {
            "type": "snapshot_end",
            "snapshot_time": snapshot.time,
            "partition": partition,
            "partitions": partitions,
        }
        producer.send(RAW, marker, partition=partition)
    producer.flush()


def run(client: OpenSkyClient, producer: SafeProducer, stop) -> None:
    interval = poll_interval(client.has_account, settings.poll_seconds)
    log.info(
        "OpenSky access: %s, one request every %d seconds", "account" if client.has_account else "anonymous", interval
    )
    last: Snapshot | None = None

    while not stop.is_set():
        wait = interval
        try:
            snapshot = client.fetch()
            if not snapshot.flights or (last and snapshot.time <= last.time):
                log.warning("No new data from OpenSky")
            elif lost_half_of_the_sky(snapshot, last):
                log.warning("Refused: %d aircraft, %d just before", len(snapshot.flights), len(last.flights))
            else:
                publish(snapshot, producer)
                last = snapshot
                log.info("Published %d aircraft", len(snapshot.flights))
        except RateLimited as error:
            log.warning("%s", error)
            wait = max(interval, error.retry_after)
        except (requests.RequestException, ValueError, KeyError, IndexError, TypeError) as error:
            # A gap in the data is honest. Invented flights would poison the training data.
            log.error("OpenSky request failed, nothing is published: %s", error)
        stop.wait(wait)


if __name__ == "__main__":
    setup_logging()
    run(OpenSkyClient(), SafeProducer(), stop_on_signal())
